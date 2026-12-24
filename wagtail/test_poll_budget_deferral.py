"""Offline scheduler probe and budget regression, no live requests."""
import tempfile
import unittest
from wagtail.autonomous import AutonomousScheduler
from wagtail.core_state import WagtailCoreStore

class PollBudgetDeferralTests(unittest.TestCase):
    def test_continuing_change_is_not_consumed_by_budget_denial(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = WagtailCoreStore(tmp)
            try:
                body = ['version A']
                calls = []
                notified = []
                def turn(sid, prompt, scopes):
                    calls.append(sid)
                    return 'fake summary', 1
                sched = AutonomousScheduler(
                    store, brain_turn_fn=turn,
                    http_fetch=lambda *_: (200, body[0]),
                    notify_fn=lambda *args: notified.append(args),
                )
                store.set_runtime_config('auto_tasks.daily_brain_budget',1,updated_by='test')
                consumer = store.create_autonomous_task(
                    kind='schedule', title='budget consumer', goal_prompt='fake',
                    executor='brain_turn', schedule_spec={'mode':'once','run_at':100},
                    next_run_at=100,
                )
                poll = store.create_autonomous_task(
                    kind='poll',title='track status',goal_prompt='fake',
                    executor='brain_turn',probe_spec={
                        'type':'http_check','url':'https://example.invalid/status',
                        'trigger_mode':'on_change','interval_s':60},
                    next_run_at=101,max_fires=0,
                )
                tid = poll['task_id']
                sched.tick(now_ts=100)
                self.assertEqual(len(calls),1)
                self.assertEqual(sched.tick(now_ts=101)[0]['outcome'],'probe_unmatched')
                body[0]='version B'
                self.assertEqual(sched.tick(now_ts=161)[0]['outcome'],'failed')
                self.assertIn('daily_brain_budget_exceeded',store.get_autonomous_task(tid)['last_result_md'])
                self.assertEqual(len(calls),1)
                # Capacity becomes available before next observation.
                store.set_runtime_config('auto_tasks.daily_brain_budget',2,updated_by='test')
                # Recreate both scheduler and store after the deferral.
                store.close()
                store = WagtailCoreStore(tmp)
                sched = AutonomousScheduler(store, brain_turn_fn=turn,
                                            http_fetch=lambda *_: (200, body[0]),
                                            notify_fn=lambda *args: notified.append(args))
                results=sched.tick(now_ts=221)
                self.assertEqual(results[0]['outcome'],'succeeded')
                self.assertEqual(calls[-1],f'auto-{tid}')
                self.assertEqual(store.get_autonomous_task(tid)['fire_count'],1)
                self.assertEqual(sched.tick(now_ts=281)[0]['outcome'],'probe_unmatched')
                self.assertEqual(len(calls),2)
            finally:
                store.close()


    def test_executor_error_after_start_does_not_replay_on_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = WagtailCoreStore(tmp)
            try:
                body = ['version A']
                calls = []
                def turn(sid, prompt, scopes):
                    calls.append(sid)
                    raise OSError('mocked failure after callback started')
                sched = AutonomousScheduler(store, brain_turn_fn=turn,
                                            http_fetch=lambda *_: (200, body[0]))
                poll = store.create_autonomous_task(
                    kind='poll',title='track status',goal_prompt='fake',
                    executor='brain_turn',probe_spec={
                        'type':'http_check','url':'https://example.invalid/status',
                        'trigger_mode':'on_change','interval_s':60},
                    next_run_at=101,max_fires=0)
                self.assertEqual(sched.tick(now_ts=101)[0]['outcome'],'probe_unmatched')
                body[0]='version B'
                self.assertEqual(sched.tick(now_ts=161)[0]['outcome'],'failed')
                self.assertEqual(sched.tick(now_ts=221)[0]['outcome'],'probe_unmatched')
                self.assertEqual(len(calls),1)
            finally:
                store.close()

    def test_unconfigured_executor_can_resume_on_still_changed_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = WagtailCoreStore(tmp)
            try:
                body = ['version A']
                sched = AutonomousScheduler(store,http_fetch=lambda *_: (200,body[0]))
                poll = store.create_autonomous_task(
                    kind='poll',title='track status',goal_prompt='fake',
                    executor='brain_turn',probe_spec={
                        'type':'http_check','url':'https://example.invalid/status',
                        'trigger_mode':'on_change','interval_s':60},
                    next_run_at=101,max_fires=0)
                self.assertEqual(sched.tick(now_ts=101)[0]['outcome'],'probe_unmatched')
                body[0]='version B'
                self.assertEqual(sched.tick(now_ts=161)[0]['outcome'],'failed')
                sched.brain_turn_fn=lambda *_: ('fake report',1)
                self.assertEqual(sched.tick(now_ts=221)[0]['outcome'],'succeeded')
                self.assertEqual(sched.tick(now_ts=281)[0]['outcome'],'probe_unmatched')
            finally:
                store.close()

    def test_expiry_still_wins_over_a_deferred_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = WagtailCoreStore(tmp)
            try:
                body=['version A']
                sched=AutonomousScheduler(store,http_fetch=lambda *_:(200,body[0]))
                poll=store.create_autonomous_task(
                    kind='poll',title='track status',goal_prompt='fake',
                    executor='brain_turn',probe_spec={
                        'type':'http_check','url':'https://example.invalid/status',
                        'trigger_mode':'on_change','interval_s':60},
                    next_run_at=101,max_fires=0,expires_at=200)
                sched.tick(now_ts=101)
                body[0]='version B'
                self.assertEqual(sched.tick(now_ts=161)[0]['outcome'],'failed')
                self.assertEqual(sched.tick(now_ts=221)[0]['outcome'],'expired')
                self.assertEqual(store.get_autonomous_task(poll['task_id'])['fire_count'],0)
            finally:
                store.close()
