"""Pure-stdlib WeChat ClawBot (iLink) transport, CDN media & outbox infrastructure.

This module carries forward all handset-verified invariants without third-party wheels:
1. Single long-poll owner (`SingleOwnerLock` via `fcntl.flock` + PID lockfile).
2. Fail-closed `allow_from` gate evaluated BEFORE storing `context_token`,
   downloading CDN attachments, or invoking any backend handler.
3. Self-echo suppression (`message_type == 1` inbound only; `2` ignored).
4. Anti-burst reply discipline: plain-text Markdown cleanup + at most 2 bubbles
   per reply, with one backoff retry on `ret=-2, prepare failed`.
5. Atomic `0o600` state files (`cursor.json`, `context_tokens.json`,
   `push_count.json`) backward-compatible with existing `L1/bot` deployments,
   plus file-queued `outbox/` draining within a daily proactive push budget.
6. Strictly validated Weixin CDN (`*.weixin.qq.com`, HTTPS-only, no redirects)
   AES-128-ECB/PKCS7 file download & upload (pure-stdlib FIPS-197 AES-128 with
   automatic `cryptography` C-extension acceleration when available).
"""

from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from dataclasses import dataclass, field
import hashlib
import http.client
import json
import os
import pathlib
import random
import re
import socket
import ssl
import sys
import threading
import time
from typing import Callable, Iterator
import urllib.error
import urllib.parse
import urllib.request
import uuid

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]


DEFAULT_ILINK_BASE = "https://ilinkai.weixin.qq.com"
DEFAULT_CDN_BASE = "https://novac2c.cdn.weixin.qq.com/c2c"
CHANNEL_VERSION = "1.0.2"

ITEM_TEXT = 1
ITEM_IMAGE = 2
ITEM_VOICE = 3
ITEM_FILE = 4
UPLOAD_MEDIA_IMAGE = 1
UPLOAD_MEDIA_FILE = 3
MSG_TYPE_INBOUND = 1
MSG_TYPE_OUTBOUND_ECHO = 2

DEFAULT_MAX_MSG_CHARS = 3500
DEFAULT_MAX_FILE_BYTES = 10 * 1024 * 1024
DEFAULT_CONTEXT_TTL_S = 24 * 3600
DEFAULT_PUSH_BUDGET = 5
_RELAY_ID_RE = re.compile(r"[0-9]{16}-[0-9a-f]{8}")


class ILinkError(RuntimeError):
    """Base error for iLink protocol or transport failures."""


class TokenExpired(ILinkError):
    """Raised on ``errcode == -14`` when ``bot_token`` requires QR re-login."""


class PrepareFailed(ILinkError):
    """Raised on ``ret == -2`` ('prepare failed') burst rate-limit for a ``context_token``."""


@dataclass(frozen=True)
class ReceivedFile:
    path: pathlib.Path
    name: str
    size: int
    sha256: str
    media_kind: str = "file"
    mime_type: str = "application/octet-stream"


@dataclass
class WeixinInboundMsg:
    sender_id: str
    text: str
    context_token: str
    raw: dict = field(default_factory=dict)
    media_items: list[dict] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Pure-Python FIPS-197 AES-128-ECB + RFC 5652 PKCS#7 (with optional C fast-path)
# ---------------------------------------------------------------------------

_AES_SBOX = (
    0x63, 0x7C, 0x77, 0x7B, 0xF2, 0x6B, 0x6F, 0xC5, 0x30, 0x01, 0x67, 0x2B, 0xFE, 0xD7, 0xAB, 0x76,
    0xCA, 0x82, 0xC9, 0x7D, 0xFA, 0x59, 0x47, 0xF0, 0xAD, 0xD4, 0xA2, 0xAF, 0x9C, 0xA4, 0x72, 0xC0,
    0xB7, 0xFD, 0x93, 0x26, 0x36, 0x3F, 0xF7, 0xCC, 0x34, 0xA5, 0xE5, 0xF1, 0x71, 0xD8, 0x31, 0x15,
    0x04, 0xC7, 0x23, 0xC3, 0x18, 0x96, 0x05, 0x9A, 0x07, 0x12, 0x80, 0xE2, 0xEB, 0x27, 0xB2, 0x75,
    0x09, 0x83, 0x2C, 0x1A, 0x1B, 0x6E, 0x5A, 0xA0, 0x52, 0x3B, 0xD6, 0xB3, 0x29, 0xE3, 0x2F, 0x84,
    0x53, 0xD1, 0x00, 0xED, 0x20, 0xFC, 0xB1, 0x5B, 0x6A, 0xCB, 0xBE, 0x39, 0x4A, 0x4C, 0x58, 0xCF,
    0xD0, 0xEF, 0xAA, 0xFB, 0x43, 0x4D, 0x33, 0x85, 0x45, 0xF9, 0x02, 0x7F, 0x50, 0x3C, 0x9F, 0xA8,
    0x51, 0xA3, 0x40, 0x8F, 0x92, 0x9D, 0x38, 0xF5, 0xBC, 0xB6, 0xDA, 0x21, 0x10, 0xFF, 0xF3, 0xD2,
    0xCD, 0x0C, 0x13, 0xEC, 0x5F, 0x97, 0x44, 0x17, 0xC4, 0xA7, 0x7E, 0x3D, 0x64, 0x5D, 0x19, 0x73,
    0x60, 0x81, 0x4F, 0xDC, 0x22, 0x2A, 0x90, 0x88, 0x46, 0xEE, 0xB8, 0x14, 0xDE, 0x5E, 0x0B, 0xDB,
    0xE0, 0x32, 0x3A, 0x0A, 0x49, 0x06, 0x24, 0x5C, 0xC2, 0xD3, 0xAC, 0x62, 0x91, 0x95, 0xE4, 0x79,
    0xE7, 0xC8, 0x37, 0x6D, 0x8D, 0xD5, 0x4E, 0xA9, 0x6C, 0x56, 0xF4, 0xEA, 0x65, 0x7A, 0xAE, 0x08,
    0xBA, 0x78, 0x25, 0x2E, 0x1C, 0xA6, 0xB4, 0xC6, 0xE8, 0xDD, 0x74, 0x1F, 0x4B, 0xBD, 0x8B, 0x8A,
    0x70, 0x3E, 0xB5, 0x66, 0x48, 0x03, 0xF6, 0x0E, 0x61, 0x35, 0x57, 0xB9, 0x86, 0xC1, 0x1D, 0x9E,
    0xE1, 0xF8, 0x98, 0x11, 0x69, 0xD9, 0x8E, 0x94, 0x9B, 0x1E, 0x87, 0xE9, 0xCE, 0x55, 0x28, 0xDF,
    0x8C, 0xA1, 0x89, 0x0D, 0xBF, 0xE6, 0x42, 0x68, 0x41, 0x99, 0x2D, 0x0F, 0xB0, 0x54, 0xBB, 0x16,
)
_AES_INV_SBOX = tuple(_AES_SBOX.index(i) for i in range(256))
_AES_RCON = (0x00, 0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1B, 0x36)
_GF_MUL2 = tuple(((i << 1) ^ 0x11B) & 0xFF if (i & 0x80) else (i << 1) for i in range(256))
_GF_MUL3 = tuple(_GF_MUL2[i] ^ i for i in range(256))
_GF_MUL9 = tuple(_GF_MUL2[_GF_MUL2[_GF_MUL2[i]]] ^ i for i in range(256))
_GF_MUL11 = tuple(_GF_MUL2[_GF_MUL2[_GF_MUL2[i]] ^ i] ^ i for i in range(256))
_GF_MUL13 = tuple(_GF_MUL2[_GF_MUL2[_GF_MUL2[i] ^ i]] ^ i for i in range(256))
_GF_MUL14 = tuple(_GF_MUL2[_GF_MUL2[_GF_MUL2[i] ^ i] ^ i] for i in range(256))


def _aes128_expand_key(key: bytes) -> list[bytes]:
    if len(key) != 16:
        raise ValueError("AES-128 requires a 16-byte key")
    words = [list(key[i : i + 4]) for i in range(0, 16, 4)]
    for i in range(4, 44):
        temp = list(words[i - 1])
        if i % 4 == 0:
            temp = [
                _AES_SBOX[temp[1]] ^ _AES_RCON[i // 4],
                _AES_SBOX[temp[2]],
                _AES_SBOX[temp[3]],
                _AES_SBOX[temp[0]],
            ]
        prev = words[i - 4]
        words.append([prev[j] ^ temp[j] for j in range(4)])
    return [bytes(words[r * 4] + words[r * 4 + 1] + words[r * 4 + 2] + words[r * 4 + 3]) for r in range(11)]


def _aes128_encrypt_block(block: bytes, round_keys: list[bytes]) -> bytes:
    rk0 = round_keys[0]
    s = [block[i] ^ rk0[i] for i in range(16)]
    for r in range(1, 10):
        rk = round_keys[r]
        # SubBytes + ShiftRows
        t0, t1, t2, t3 = _AES_SBOX[s[0]], _AES_SBOX[s[5]], _AES_SBOX[s[10]], _AES_SBOX[s[15]]
        t4, t5, t6, t7 = _AES_SBOX[s[4]], _AES_SBOX[s[9]], _AES_SBOX[s[14]], _AES_SBOX[s[3]]
        t8, t9, t10, t11 = _AES_SBOX[s[8]], _AES_SBOX[s[13]], _AES_SBOX[s[2]], _AES_SBOX[s[7]]
        t12, t13, t14, t15 = _AES_SBOX[s[12]], _AES_SBOX[s[1]], _AES_SBOX[s[6]], _AES_SBOX[s[11]]
        # MixColumns + AddRoundKey
        s = [
            _GF_MUL2[t0] ^ _GF_MUL3[t1] ^ t2 ^ t3 ^ rk[0],
            t0 ^ _GF_MUL2[t1] ^ _GF_MUL3[t2] ^ t3 ^ rk[1],
            t0 ^ t1 ^ _GF_MUL2[t2] ^ _GF_MUL3[t3] ^ rk[2],
            _GF_MUL3[t0] ^ t1 ^ t2 ^ _GF_MUL2[t3] ^ rk[3],
            _GF_MUL2[t4] ^ _GF_MUL3[t5] ^ t6 ^ t7 ^ rk[4],
            t4 ^ _GF_MUL2[t5] ^ _GF_MUL3[t6] ^ t7 ^ rk[5],
            t4 ^ t5 ^ _GF_MUL2[t6] ^ _GF_MUL3[t7] ^ rk[6],
            _GF_MUL3[t4] ^ t5 ^ t6 ^ _GF_MUL2[t7] ^ rk[7],
            _GF_MUL2[t8] ^ _GF_MUL3[t9] ^ t10 ^ t11 ^ rk[8],
            t8 ^ _GF_MUL2[t9] ^ _GF_MUL3[t10] ^ t11 ^ rk[9],
            t8 ^ t9 ^ _GF_MUL2[t10] ^ _GF_MUL3[t11] ^ rk[10],
            _GF_MUL3[t8] ^ t9 ^ t10 ^ _GF_MUL2[t11] ^ rk[11],
            _GF_MUL2[t12] ^ _GF_MUL3[t13] ^ t14 ^ t15 ^ rk[12],
            t12 ^ _GF_MUL2[t13] ^ _GF_MUL3[t14] ^ t15 ^ rk[13],
            t12 ^ t13 ^ _GF_MUL2[t14] ^ _GF_MUL3[t15] ^ rk[14],
            _GF_MUL3[t12] ^ t13 ^ t14 ^ _GF_MUL2[t15] ^ rk[15],
        ]
    rk10 = round_keys[10]
    return bytes([
        _AES_SBOX[s[0]] ^ rk10[0], _AES_SBOX[s[5]] ^ rk10[1], _AES_SBOX[s[10]] ^ rk10[2], _AES_SBOX[s[15]] ^ rk10[3],
        _AES_SBOX[s[4]] ^ rk10[4], _AES_SBOX[s[9]] ^ rk10[5], _AES_SBOX[s[14]] ^ rk10[6], _AES_SBOX[s[3]] ^ rk10[7],
        _AES_SBOX[s[8]] ^ rk10[8], _AES_SBOX[s[13]] ^ rk10[9], _AES_SBOX[s[2]] ^ rk10[10], _AES_SBOX[s[7]] ^ rk10[11],
        _AES_SBOX[s[12]] ^ rk10[12], _AES_SBOX[s[1]] ^ rk10[13], _AES_SBOX[s[6]] ^ rk10[14], _AES_SBOX[s[11]] ^ rk10[15],
    ])


def _aes128_decrypt_block(block: bytes, round_keys: list[bytes]) -> bytes:
    rk10 = round_keys[10]
    s = [block[i] ^ rk10[i] for i in range(16)]
    for r in range(9, 0, -1):
        rk = round_keys[r]
        # InvShiftRows + InvSubBytes + AddRoundKey
        u0 = _AES_INV_SBOX[s[0]] ^ rk[0]
        u1 = _AES_INV_SBOX[s[13]] ^ rk[1]
        u2 = _AES_INV_SBOX[s[10]] ^ rk[2]
        u3 = _AES_INV_SBOX[s[7]] ^ rk[3]
        u4 = _AES_INV_SBOX[s[4]] ^ rk[4]
        u5 = _AES_INV_SBOX[s[1]] ^ rk[5]
        u6 = _AES_INV_SBOX[s[14]] ^ rk[6]
        u7 = _AES_INV_SBOX[s[11]] ^ rk[7]
        u8 = _AES_INV_SBOX[s[8]] ^ rk[8]
        u9 = _AES_INV_SBOX[s[5]] ^ rk[9]
        u10 = _AES_INV_SBOX[s[2]] ^ rk[10]
        u11 = _AES_INV_SBOX[s[15]] ^ rk[11]
        u12 = _AES_INV_SBOX[s[12]] ^ rk[12]
        u13 = _AES_INV_SBOX[s[9]] ^ rk[13]
        u14 = _AES_INV_SBOX[s[6]] ^ rk[14]
        u15 = _AES_INV_SBOX[s[3]] ^ rk[15]
        # InvMixColumns
        s = [
            _GF_MUL14[u0] ^ _GF_MUL11[u1] ^ _GF_MUL13[u2] ^ _GF_MUL9[u3],
            _GF_MUL9[u0] ^ _GF_MUL14[u1] ^ _GF_MUL11[u2] ^ _GF_MUL13[u3],
            _GF_MUL13[u0] ^ _GF_MUL9[u1] ^ _GF_MUL14[u2] ^ _GF_MUL11[u3],
            _GF_MUL11[u0] ^ _GF_MUL13[u1] ^ _GF_MUL9[u2] ^ _GF_MUL14[u3],
            _GF_MUL14[u4] ^ _GF_MUL11[u5] ^ _GF_MUL13[u6] ^ _GF_MUL9[u7],
            _GF_MUL9[u4] ^ _GF_MUL14[u5] ^ _GF_MUL11[u6] ^ _GF_MUL13[u7],
            _GF_MUL13[u4] ^ _GF_MUL9[u5] ^ _GF_MUL14[u6] ^ _GF_MUL11[u7],
            _GF_MUL11[u4] ^ _GF_MUL13[u5] ^ _GF_MUL9[u6] ^ _GF_MUL14[u7],
            _GF_MUL14[u8] ^ _GF_MUL11[u9] ^ _GF_MUL13[u10] ^ _GF_MUL9[u11],
            _GF_MUL9[u8] ^ _GF_MUL14[u9] ^ _GF_MUL11[u10] ^ _GF_MUL13[u11],
            _GF_MUL13[u8] ^ _GF_MUL9[u9] ^ _GF_MUL14[u10] ^ _GF_MUL11[u11],
            _GF_MUL11[u8] ^ _GF_MUL13[u9] ^ _GF_MUL9[u10] ^ _GF_MUL14[u11],
            _GF_MUL14[u12] ^ _GF_MUL11[u13] ^ _GF_MUL13[u14] ^ _GF_MUL9[u15],
            _GF_MUL9[u12] ^ _GF_MUL14[u13] ^ _GF_MUL11[u14] ^ _GF_MUL13[u15],
            _GF_MUL13[u12] ^ _GF_MUL9[u13] ^ _GF_MUL14[u14] ^ _GF_MUL11[u15],
            _GF_MUL11[u12] ^ _GF_MUL13[u13] ^ _GF_MUL9[u14] ^ _GF_MUL14[u15],
        ]
    rk0 = round_keys[0]
    return bytes([
        _AES_INV_SBOX[s[0]] ^ rk0[0], _AES_INV_SBOX[s[13]] ^ rk0[1], _AES_INV_SBOX[s[10]] ^ rk0[2], _AES_INV_SBOX[s[7]] ^ rk0[3],
        _AES_INV_SBOX[s[4]] ^ rk0[4], _AES_INV_SBOX[s[1]] ^ rk0[5], _AES_INV_SBOX[s[14]] ^ rk0[6], _AES_INV_SBOX[s[11]] ^ rk0[7],
        _AES_INV_SBOX[s[8]] ^ rk0[8], _AES_INV_SBOX[s[5]] ^ rk0[9], _AES_INV_SBOX[s[2]] ^ rk0[10], _AES_INV_SBOX[s[15]] ^ rk0[11],
        _AES_INV_SBOX[s[12]] ^ rk0[12], _AES_INV_SBOX[s[9]] ^ rk0[13], _AES_INV_SBOX[s[6]] ^ rk0[14], _AES_INV_SBOX[s[3]] ^ rk0[15],
    ])


def pkcs7_pad(data: bytes, block_size: int = 16) -> bytes:
    pad_len = block_size - (len(data) % block_size)
    return data + bytes([pad_len] * pad_len)


def pkcs7_unpad(padded: bytes, block_size: int = 16) -> bytes:
    if not padded or len(padded) % block_size != 0:
        raise ValueError("invalid PKCS#7 ciphertext length")
    pad_len = padded[-1]
    if pad_len < 1 or pad_len > block_size:
        raise ValueError("invalid PKCS#7 padding byte")
    # Constant-time padding check across all trailing bytes
    diff = 0
    for b in padded[-pad_len:]:
        diff |= b ^ pad_len
    if diff != 0:
        raise ValueError("corrupt PKCS#7 padding")
    return padded[:-pad_len]


def aes128_ecb_pkcs7(data: bytes, key: bytes, *, encrypt: bool, force_stdlib: bool = False) -> bytes:
    """Encrypt or decrypt ``data`` with AES-128-ECB + PKCS#7 (stdlib or optional ``cryptography``)."""
    if len(key) != 16:
        raise ValueError("AES-128 key must be 16 bytes")
    if not force_stdlib:
        try:
            from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes  # type: ignore

            cipher = Cipher(algorithms.AES(key), modes.ECB())
            if encrypt:
                padded = pkcs7_pad(data, 16)
                enc = cipher.encryptor()
                return enc.update(padded) + enc.finalize()
            if not data or len(data) % 16 != 0:
                raise ValueError("invalid AES-128-ECB ciphertext length")
            dec = cipher.decryptor()
            return pkcs7_unpad(dec.update(data) + dec.finalize(), 16)
        except ImportError:
            pass

    rks = _aes128_expand_key(key)
    if encrypt:
        padded = pkcs7_pad(data, 16)
        return b"".join(_aes128_encrypt_block(padded[i : i + 16], rks) for i in range(0, len(padded), 16))
    if not data or len(data) % 16 != 0:
        raise ValueError("invalid AES-128-ECB ciphertext length")
    raw = b"".join(_aes128_decrypt_block(data[i : i + 16], rks) for i in range(0, len(data), 16))
    return pkcs7_unpad(raw, 16)


def decode_weixin_aes_key(encoded_key: str) -> bytes:
    """Decode iLink ``media.aes_key`` (base64 of 16 raw bytes or base64 of 32-char hex string)."""
    decoded = base64.b64decode((encoded_key or "").strip(), validate=True)
    if len(decoded) == 16:
        return decoded
    if len(decoded) == 32 and re.fullmatch(rb"[0-9a-fA-F]{32}", decoded):
        return bytes.fromhex(decoded.decode("ascii"))
    raise ValueError("invalid Weixin media AES key")


# ---------------------------------------------------------------------------
# Stdlib IPv4-Preferred HTTPS + No-Redirect Transport Helpers
# ---------------------------------------------------------------------------


def _connect_preferred_socket(host: str, port: int, timeout: float | None, *, prefer_ipv4: bool) -> socket.socket:
    families = (socket.AF_INET, socket.AF_INET6) if prefer_ipv4 else (socket.AF_UNSPEC,)
    last_err: OSError | None = None
    for fam in families:
        try:
            infos = socket.getaddrinfo(host, port, fam, socket.SOCK_STREAM)
        except socket.gaierror as exc:
            last_err = exc
            continue
        for af, socktype, proto, _, sa in infos:
            sock: socket.socket | None = None
            try:
                sock = socket.socket(af, socktype, proto)
                if timeout is not None and timeout is not socket._GLOBAL_DEFAULT_TIMEOUT:  # type: ignore[attr-defined]
                    sock.settimeout(timeout)
                sock.connect(sa)
                return sock
            except OSError as exc:
                last_err = exc
                if sock is not None:
                    sock.close()
        # If IPv4 family returned addresses and all failed, still allow fallback if none existed
    if last_err is not None:
        raise last_err
    raise OSError(f"unable to resolve {host}:{port}")


class _IPv4PreferredHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, *args, prefer_ipv4: bool = True, **kwargs):
        super().__init__(host, *args, **kwargs)
        self._prefer_ipv4 = prefer_ipv4

    def connect(self) -> None:
        raw_sock = _connect_preferred_socket(
            self.host,
            self.port,
            self.timeout,
            prefer_ipv4=self._prefer_ipv4,
        )
        if self._tunnel_host:
            self.sock = raw_sock
            self._tunnel()
            server_host = self._tunnel_host
        else:
            server_host = self.host
        self.sock = self._context.wrap_socket(raw_sock, server_hostname=server_host)


class _IPv4HTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, context: ssl.SSLContext | None = None, *, prefer_ipv4: bool = True):
        super().__init__(context=context)
        self._ctx = context or ssl.create_default_context()
        self._prefer_ipv4 = prefer_ipv4

    def https_open(self, req: urllib.request.Request):
        return self.do_open(
            lambda host, **kw: _IPv4PreferredHTTPSConnection(
                host,
                prefer_ipv4=self._prefer_ipv4,
                **kw,
            ),
            req,
            context=self._ctx,
        )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if fp is not None:
            try:
                fp.close()
            except OSError:
                pass
        raise urllib.error.HTTPError(req.full_url, code, f"Redirects forbidden ({code})", headers, None)


def _build_http_opener(
    *,
    prefer_ipv4: bool = True,
    allow_redirects: bool = False,
    ca_cert: str | pathlib.Path | None = None,
) -> urllib.request.OpenerDirector:
    ctx = ssl.create_default_context(cafile=str(ca_cert)) if ca_cert else ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    handlers: list[urllib.request.BaseHandler] = [_IPv4HTTPSHandler(ctx, prefer_ipv4=prefer_ipv4)]
    if not allow_redirects:
        handlers.append(_NoRedirectHandler())
    return urllib.request.build_opener(*handlers)


def _atomic_write_json(path: pathlib.Path, obj: dict, *, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
    os.chmod(tmp, mode)
    tmp.replace(path)


# ---------------------------------------------------------------------------
# Pure-Stdlib iLink Protocol Client
# ---------------------------------------------------------------------------


def _random_wechat_uin() -> str:
    return base64.b64encode(str(random.getrandbits(32)).encode("ascii")).decode("ascii")


class ILinkClient:
    """Zero-dependency stdlib client for WeChat ClawBot iLink endpoints."""

    def __init__(
        self,
        token: str,
        *,
        base_url: str = DEFAULT_ILINK_BASE,
        first_login: str | None = None,
        token_path: str | pathlib.Path | None = None,
        prefer_ipv4: bool = True,
        opener: urllib.request.OpenerDirector | None = None,
    ):
        clean_tok = (token or "").strip()
        if not clean_tok:
            raise ValueError("iLink bot_token must be non-empty")
        self.token = clean_tok
        self.base_url = (base_url or DEFAULT_ILINK_BASE).rstrip("/")
        self.first_login = first_login
        self.token_path = pathlib.Path(token_path) if token_path else None
        self._opener = opener or _build_http_opener(prefer_ipv4=prefer_ipv4, allow_redirects=False)

    @classmethod
    def from_token_file(
        cls,
        token_path: str | pathlib.Path,
        *,
        prefer_ipv4: bool = True,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> "ILinkClient":
        p = pathlib.Path(token_path)
        if not p.is_file():
            raise FileNotFoundError(f"iLink token file not found: {p}")
        data = json.loads(p.read_text(encoding="utf-8"))
        bot_token = str(data.get("bot_token") or "").strip()
        if not bot_token:
            raise ValueError(f"iLink token file missing 'bot_token': {p}")
        return cls(
            bot_token,
            base_url=str(data.get("baseurl") or DEFAULT_ILINK_BASE),
            first_login=str(data.get("first_login") or "") or None,
            token_path=p,
            prefer_ipv4=prefer_ipv4,
            opener=opener,
        )

    def _redact(self, msg: str) -> str:
        return (msg or "").replace(self.token, "<REDACTED_ILINK_TOKEN>")

    def _headers(self) -> dict[str, str]:
        return {
            "Content-Type": "application/json",
            "AuthorizationType": "ilink_bot_token",
            "X-WECHAT-UIN": _random_wechat_uin(),
            "Authorization": f"Bearer {self.token}",
        }

    def post(self, path: str, body: dict, *, timeout_s: float = 42.0) -> tuple[int, dict]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        payload = {**body, "base_info": {"channel_version": CHANNEL_VERSION}}
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=raw, headers=self._headers(), method="POST")
        try:
            with self._opener.open(req, timeout=float(timeout_s)) as resp:
                status = int(getattr(resp, "status", 200))
                resp_bytes = resp.read()
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="ignore")[:300]
            except OSError:
                pass
            finally:
                try:
                    exc.close()
                except OSError:
                    pass
            raise ILinkError(self._redact(f"iLink HTTP {exc.code} on {path}: {err_body}")) from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise ILinkError(self._redact(f"iLink network error on {path}: {exc}")) from None

        try:
            parsed = json.loads(resp_bytes.decode("utf-8", errors="replace")) if resp_bytes else {}
        except json.JSONDecodeError:
            parsed = {"_raw": self._redact(resp_bytes.decode("utf-8", errors="replace")[:300])}

        if isinstance(parsed, dict):
            if parsed.get("errcode") == -14:
                raise TokenExpired("iLink bot_token expired (errcode=-14); QR re-login required")
            if parsed.get("ret") == -2 and "prepare" in str(parsed.get("errmsg") or "").lower():
                raise PrepareFailed("iLink burst limit reached (ret=-2, prepare failed)")
        return status, parsed

    def get_updates(self, cursor: str = "", sync: str = "", *, timeout_s: float = 42.0) -> dict:
        _, data = self.post(
            "ilink/bot/getupdates",
            {"get_updates_buf": cursor, "sync_buf": sync},
            timeout_s=timeout_s,
        )
        return data

    def send_items(
        self,
        to_user_id: str,
        context_token: str,
        items: list[dict],
        *,
        client_id: str | None = None,
        timeout_s: float = 20.0,
    ) -> dict:
        if not to_user_id or not context_token:
            raise ValueError("send_items requires non-empty to_user_id and context_token")
        msg = {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id or f"wagtail-{uuid.uuid4()}",
            "message_type": MSG_TYPE_OUTBOUND_ECHO,
            "message_state": 2,
            "context_token": context_token,
            "item_list": items,
        }
        _, data = self.post("ilink/bot/sendmessage", {"msg": msg}, timeout_s=timeout_s)
        if isinstance(data, dict):
            ret = data.get("ret")
            errcode = data.get("errcode")
            ret_bad = ret is not None and str(ret).strip() not in ("", "0")
            err_bad = errcode is not None and str(errcode).strip() not in ("", "0")
            if ret_bad or err_bad:
                errmsg = str(data.get("errmsg") or "").strip()[:200]
                raise ILinkError(
                    self._redact(
                        f"iLink sendmessage rejected (ret={ret}, errcode={errcode}): {errmsg}"
                    )
                )
        return data

    def send_text(
        self,
        to_user_id: str,
        context_token: str,
        text: str,
        *,
        client_id: str | None = None,
        timeout_s: float = 20.0,
    ) -> dict:
        return self.send_items(
            to_user_id,
            context_token,
            [{"type": ITEM_TEXT, "text_item": {"text": text}}],
            client_id=client_id,
            timeout_s=timeout_s,
        )

    @classmethod
    def qr_login(
        cls,
        token_path: str | pathlib.Path,
        *,
        base_url: str = DEFAULT_ILINK_BASE,
        prefer_ipv4: bool = True,
        poll_attempts: int = 180,
        poll_interval_s: float = 2.0,
        opener: urllib.request.OpenerDirector | None = None,
        output_fn: Callable[[str], None] = print,
    ) -> "ILinkClient":
        """Interactive QR login writing a `0o600` `.ilink_token.json`."""
        eff_opener = opener or _build_http_opener(prefer_ipv4=prefer_ipv4, allow_redirects=False)
        clean_base = base_url.rstrip("/")
        qr_url = f"{clean_base}/ilink/bot/get_bot_qrcode?bot_type=3"
        with eff_opener.open(urllib.request.Request(qr_url, method="GET"), timeout=20.0) as resp:
            qr_data = json.loads(resp.read().decode("utf-8"))
        content = str(qr_data.get("qrcode_img_content") or qr_data.get("qrcode") or "")
        qr_key = str(qr_data["qrcode"])
        output_fn(f"\n请用微信扫描下方二维码链接完成绑定：\n  {content}\n")

        status_base = f"{clean_base}/ilink/bot/get_qrcode_status?qrcode={urllib.parse.quote(qr_key, safe='')}"
        for _ in range(max(1, int(poll_attempts))):
            time.sleep(max(0.05, float(poll_interval_s)))
            try:
                with eff_opener.open(urllib.request.Request(status_base, method="GET"), timeout=20.0) as s_resp:
                    s_data = json.loads(s_resp.read().decode("utf-8"))
            except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError):
                continue
            new_tok = str(s_data.get("bot_token") or "").strip()
            if new_tok:
                new_base = str(s_data.get("baseurl") or clean_base).rstrip("/")
                login_ts = time.strftime("%Y-%m-%d %H:%M:%S")
                out_path = pathlib.Path(token_path)
                _atomic_write_json(
                    out_path,
                    {"bot_token": new_tok, "baseurl": new_base, "first_login": login_ts},
                    mode=0o600,
                )
                output_fn(f"✓ 微信 iLink 绑定成功，凭据已保存至 {out_path}")
                return cls(
                    new_tok,
                    base_url=new_base,
                    first_login=login_ts,
                    token_path=out_path,
                    prefer_ipv4=prefer_ipv4,
                    opener=eff_opener,
                )
        raise TimeoutError("微信 iLink 扫码登录超时")


# ---------------------------------------------------------------------------
# State Store, Single-Owner Lock & Outbox Queue
# ---------------------------------------------------------------------------


class WeixinStateStore:
    """Atomic `0o600` file-backed cursor, context-token, push-budget & outbox store."""

    def __init__(self, state_dir: str | pathlib.Path):
        self.dir = pathlib.Path(state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.dir, 0o700)
        except OSError:
            pass
        self._lock = threading.RLock()
        self._outbox_seq = 0

    def _read(self, name: str, default):
        p = self.dir / name
        if not p.is_file():
            return default
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return default

    def _write(self, name: str, obj: dict) -> None:
        _atomic_write_json(self.dir / name, obj, mode=0o600)

    def get_cursor(self) -> tuple[str, str]:
        with self._lock:
            d = self._read("cursor.json", {})
            return str(d.get("get_updates_buf") or ""), str(d.get("sync_buf") or "")

    def set_cursor(self, get_updates_buf: str, sync_buf: str) -> None:
        with self._lock:
            self._write("cursor.json", {"get_updates_buf": get_updates_buf, "sync_buf": sync_buf})

    def remember_context(self, user_id: str, context_token: str, ts: float | None = None) -> None:
        if not user_id or not context_token:
            return
        with self._lock:
            d = self._read("context_tokens.json", {})
            if not isinstance(d, dict):
                d = {}
            d[user_id] = {"token": context_token, "ts": float(ts if ts is not None else time.time())}
            self._write("context_tokens.json", d)

    def get_context(
        self,
        user_id: str,
        *,
        max_age_s: float = DEFAULT_CONTEXT_TTL_S,
        now_ts: float | None = None,
    ) -> str | None:
        with self._lock:
            d = self._read("context_tokens.json", {})
            rec = d.get(user_id) if isinstance(d, dict) else None
            if not isinstance(rec, dict):
                return None
            tok = str(rec.get("token") or "").strip()
            if not tok:
                return None
            saved_ts = float(rec.get("ts") or 0.0)
            eff_now = float(now_ts if now_ts is not None else time.time())
            if max_age_s > 0 and saved_ts > 0 and (eff_now - saved_ts) > max_age_s:
                return None
            return tok

    def push_count_today(self, *, day_str: str | None = None) -> int:
        today = day_str or time.strftime("%Y-%m-%d")
        with self._lock:
            d = self._read("push_count.json", {})
            return int(d.get("count") or 0) if isinstance(d, dict) and d.get("day") == today else 0

    def bump_push_count(self, *, day_str: str | None = None) -> int:
        today = day_str or time.strftime("%Y-%m-%d")
        with self._lock:
            n = self.push_count_today(day_str=today) + 1
            self._write("push_count.json", {"day": today, "count": n})
            return n

    def enqueue_outbox(
        self,
        text: str,
        *,
        to_user_id: str = "",
        file_path: str = "",
        image_path: str = "",
    ) -> pathlib.Path:
        clean = (text or "").strip()
        clean_file = (file_path or "").strip()
        clean_img = (image_path or "").strip()
        if not clean and not clean_file and not clean_img:
            raise ValueError("outbox message text, file_path, or image_path must be non-empty")
        outbox = self.dir / "outbox"
        outbox.mkdir(parents=True, exist_ok=True)
        payload: dict = {"to": (to_user_id or "").strip(), "text": clean, "created_at": time.time()}
        if clean_file:
            payload["file_path"] = clean_file
        if clean_img:
            payload["image_path"] = clean_img
        with self._lock:
            self._outbox_seq = (self._outbox_seq + 1) % 1_000_000
            seq = self._outbox_seq
            fname = f"{time.time_ns():020d}-{seq:06d}-{uuid.uuid4().hex[:6]}.json"
            target = outbox / fname
            _atomic_write_json(target, payload, mode=0o600)
        return target

    def pending_relay_ids(self) -> list[str]:
        """Only complete, atomically staged files may be acknowledged."""
        with self._lock:
            directory = self.dir / ".relay-staging"
            if not directory.is_dir():
                return []
            return sorted(p.stem for p in directory.glob("*.json")
                          if p.is_file() and _RELAY_ID_RE.fullmatch(p.stem))

    def stage_relay_item(self, item: dict) -> bool:
        relay_id = item.get("relay_id")
        if not isinstance(relay_id, str) or not _RELAY_ID_RE.fullmatch(relay_id):
            raise ValueError("invalid relay item ID")
        text = str(item.get("text") or "").strip()
        file_path = str(item.get("file_path") or "").strip()
        image_path = str(item.get("image_path") or "").strip()
        if not text and not file_path and not image_path:
            raise ValueError("empty relay item")
        payload = {"to": str(item.get("to") or "").strip(), "text": text,
                   "file_path": file_path, "image_path": image_path,
                   "created_at": item.get("created_at", time.time())}
        with self._lock:
            path = self.dir / ".relay-staging" / (relay_id + ".json")
            if path.is_file():
                return False
            _atomic_write_json(path, payload, mode=0o600)
            return True

    def promote_relay_item(self, relay_id: str) -> bool:
        """Move a confirmed handoff to the existing delivery queue exactly once."""
        if not _RELAY_ID_RE.fullmatch(relay_id):
            raise ValueError("invalid relay item ID")
        with self._lock:
            source = self.dir / ".relay-staging" / (relay_id + ".json")
            if not source.is_file():
                return False
            outbox = self.dir / "outbox"
            outbox.mkdir(parents=True, exist_ok=True)
            stamp = int(relay_id.split("-", 1)[0]) * 1_000_000
            dest = outbox / f"{stamp:020d}-relay-{relay_id}.json"
            # The drainer can see only the completed rename, never staged items.
            os.replace(source, dest)
            return True

    @contextmanager
    def acquire_single_owner_lock(self):
        """Enforce single iLink long-poll daemon across threads and processes."""
        lock_path = self.dir / "daemon.lock"
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        locked = False
        try:
            if fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                except BlockingIOError:
                    existing_pid = ""
                    try:
                        existing_pid = os.pread(fd, 64, 0).decode("utf-8", errors="ignore").strip()
                    except OSError:
                        pass
                    raise RuntimeError(
                        f"another Weixin iLink daemon already holds {lock_path}"
                        + (f" (pid={existing_pid})" if existing_pid else "")
                    ) from None
            else:  # pragma: no cover
                locked = True
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            yield lock_path
        finally:
            if locked and fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                os.close(fd)
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Weixin CDN Encrypted File Transfer
# ---------------------------------------------------------------------------


def detect_image_mime(data: bytes, filename: str = "") -> str | None:
    """Detect common raster image MIME types by magic bytes (with filename fallback)."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    ext = pathlib.PurePath(filename or "").suffix.lower()
    return {
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".gif": "image/gif",
        ".webp": "image/webp",
    }.get(ext)


def extract_file_items(message: dict) -> list[dict]:
    found: list[dict] = []
    for item in message.get("item_list") or []:
        if not isinstance(item, dict) or item.get("type") != ITEM_FILE:
            continue
        f_item = item.get("file_item") or {}
        media = f_item.get("media") if isinstance(f_item, dict) else None
        if isinstance(media, dict) and (media.get("full_url") or media.get("encrypt_query_param")):
            copied = dict(f_item)
            copied.setdefault("media_kind", "file")
            found.append(copied)
    return found


def extract_image_items(message: dict) -> list[dict]:
    """Extract inbound ``ITEM_IMAGE`` (type=2) descriptors from a Weixin iLink message."""
    found: list[dict] = []
    for item in message.get("item_list") or []:
        if not isinstance(item, dict) or item.get("type") != ITEM_IMAGE:
            continue
        img_item = item.get("image_item") or {}
        if not isinstance(img_item, dict):
            continue
        media = img_item.get("media")
        if isinstance(media, dict) and (media.get("full_url") or media.get("encrypt_query_param")):
            copied = dict(img_item)
            copied["media_kind"] = "image"
            found.append(copied)
    return found


def extract_voice_items(message: dict) -> list[dict]:
    """Extract inbound ``ITEM_VOICE`` (type=3) descriptors from a Weixin iLink message."""
    found: list[dict] = []
    for item in message.get("item_list") or []:
        if not isinstance(item, dict) or item.get("type") != ITEM_VOICE:
            continue
        v_item = item.get("voice_item") or {}
        if not isinstance(v_item, dict):
            continue
        media = v_item.get("media")
        if isinstance(media, dict) and (media.get("full_url") or media.get("encrypt_query_param")):
            copied = dict(v_item)
            copied["media_kind"] = "voice"
            copied.setdefault("file_name", "voice.silk")
            found.append(copied)
    return found


def extract_media_items(message: dict) -> list[dict]:
    """Extract image, voice, and file attachments from an inbound iLink message."""
    return [*extract_image_items(message), *extract_voice_items(message), *extract_file_items(message)]


def safe_filename(value: str | None) -> str:
    name = pathlib.PurePath((value or "file.bin").replace("\\", "/")).name
    name = re.sub(r"[^\w.()\-\u4e00-\u9fff ]+", "_", name, flags=re.UNICODE).strip(" .")
    return name[:160] or "file.bin"


def build_weixin_cdn_url(
    media: dict,
    action: str,
    *,
    filekey: str = "",
    cdn_base: str = DEFAULT_CDN_BASE,
    allow_test_http_host: str | None = None,
) -> str:
    if media.get("full_url"):
        url = str(media["full_url"]).strip()
    else:
        param = urllib.parse.quote(str(media.get("encrypt_query_param") or ""), safe="")
        url = f"{cdn_base.rstrip('/')}/{action}?encrypted_query_param={param}"
        if action == "upload":
            url += "&filekey=" + urllib.parse.quote(filekey, safe="")
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    if allow_test_http_host and host == allow_test_http_host.lower() and parsed.scheme in ("http", "https"):
        return url
    if parsed.scheme != "https" or not (host == "weixin.qq.com" or host.endswith(".weixin.qq.com")):
        raise ValueError(f"refusing non-Weixin CDN media URL: {parsed.scheme}://{host}")
    return url


class WeixinMediaTransfer:
    """Download/decrypt inbound WeChat files to `0o600` inbox and encrypt/upload outbound files."""

    def __init__(
        self,
        client: ILinkClient,
        inbox_dir: str | pathlib.Path,
        *,
        max_bytes: int = DEFAULT_MAX_FILE_BYTES,
        cdn_base: str = DEFAULT_CDN_BASE,
        prefer_ipv4: bool = True,
        opener: urllib.request.OpenerDirector | None = None,
        allow_test_http_host: str | None = None,
    ):
        self.client = client
        self.inbox_dir = pathlib.Path(inbox_dir)
        self.max_bytes = int(max_bytes)
        self.cdn_base = cdn_base
        self._opener = opener or _build_http_opener(prefer_ipv4=prefer_ipv4, allow_redirects=False)
        self._allow_test_http_host = allow_test_http_host

    def download(self, file_item: dict) -> ReceivedFile:
        media_kind = str(file_item.get("media_kind") or "file").strip().lower()
        raw_name = file_item.get("file_name")
        name = safe_filename(raw_name) if raw_name else ("image.bin" if media_kind == "image" else "file.bin")
        try:
            declared = int(file_item.get("len") or file_item.get("mid_size") or 0)
        except (TypeError, ValueError):
            declared = 0
        if declared > self.max_bytes:
            raise ValueError(f"file exceeds {self.max_bytes} byte limit")
        media = file_item.get("media") or {}
        aes_raw = (media.get("aes_key") if isinstance(media, dict) else None) or file_item.get("aeskey")
        if not isinstance(media, dict) or not aes_raw:
            raise ValueError("media item missing aes_key")
        # Support raw 32-char hex aeskey sometimes placed at image_item.aeskey
        aes_str = str(aes_raw).strip()
        if len(aes_str) == 32 and re.fullmatch(r"[0-9a-fA-F]{32}", aes_str):
            aes_str = base64.b64encode(aes_str.encode("ascii")).decode("ascii")
        url = build_weixin_cdn_url(
            {"full_url": media.get("full_url"), "encrypt_query_param": media.get("encrypt_query_param")},
            "download",
            cdn_base=self.cdn_base,
            allow_test_http_host=self._allow_test_http_host,
        )
        req = urllib.request.Request(url, method="GET")
        chunks: list[bytes] = []
        total = 0
        with self._opener.open(req, timeout=40.0) as resp:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > self.max_bytes + 16:
                    raise ValueError("encrypted CDN payload exceeds max_bytes limit")
                chunks.append(chunk)

        key = decode_weixin_aes_key(aes_str)
        plain = aes128_ecb_pkcs7(b"".join(chunks), key, encrypt=False)
        if len(plain) > self.max_bytes:
            raise ValueError("decrypted file exceeds max_bytes limit")

        img_mime = detect_image_mime(plain, name)
        if img_mime and (media_kind == "image" or name == "image.bin"):
            media_kind = "image"
            if name == "image.bin":
                ext_map = {"image/png": ".png", "image/jpeg": ".jpg", "image/gif": ".gif", "image/webp": ".webp"}
                name = f"image{ext_map.get(img_mime, '.png')}"
        mime_type = img_mime or "application/octet-stream"

        self.inbox_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.inbox_dir, 0o700)
        except OSError:
            pass
        dest = self.inbox_dir / f"{uuid.uuid4().hex[:10]}-{name}"
        part = dest.with_name(f".{dest.name}.part")
        fd = os.open(str(part), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(plain)
        os.chmod(part, 0o600)
        part.replace(dest)
        return ReceivedFile(
            dest,
            name,
            len(plain),
            hashlib.sha256(plain).hexdigest(),
            media_kind=media_kind,
            mime_type=mime_type,
        )

    def _upload_encrypted(
        self,
        to_user_id: str,
        plain: bytes,
        *,
        media_type: int,
    ) -> tuple[str, str, int]:
        if len(plain) > self.max_bytes:
            raise ValueError("outbound media exceeds max_bytes limit")
        aes_key = os.urandom(16)
        encrypted = aes128_ecb_pkcs7(plain, aes_key, encrypt=True)
        filekey = os.urandom(16).hex()

        _, upload_meta = self.client.post(
            "ilink/bot/getuploadurl",
            {
                "filekey": filekey,
                "media_type": int(media_type),
                "to_user_id": to_user_id,
                "rawsize": len(plain),
                "rawfilemd5": hashlib.md5(plain, usedforsecurity=False).hexdigest(),
                "filesize": len(encrypted),
                "no_need_thumb": True,
                "aeskey": aes_key.hex(),
            },
        )
        full_url = upload_meta.get("upload_full_url")
        upload_param = upload_meta.get("upload_param")
        if not full_url and not upload_param:
            raise ILinkError("getuploadurl returned neither upload_full_url nor upload_param")

        cdn_url = build_weixin_cdn_url(
            {"full_url": full_url, "encrypt_query_param": upload_param},
            "upload",
            filekey=filekey,
            cdn_base=self.cdn_base,
            allow_test_http_host=self._allow_test_http_host,
        )
        up_req = urllib.request.Request(
            cdn_url,
            data=encrypted,
            headers={"Content-Type": "application/octet-stream"},
            method="POST",
        )
        with self._opener.open(up_req, timeout=45.0) as up_resp:
            dl_param = up_resp.headers.get("x-encrypted-param")
        if not dl_param:
            raise ILinkError("Weixin CDN upload response missing x-encrypted-param header")

        b64_hex_key = base64.b64encode(aes_key.hex().encode("ascii")).decode("ascii")
        return dl_param, b64_hex_key, len(encrypted)

    def send_file(self, to_user_id: str, context_token: str, file_path: str | pathlib.Path, *, display_name: str | None = None) -> dict:
        p = pathlib.Path(file_path)
        plain = p.read_bytes()
        clean_name = safe_filename(display_name or p.name)
        dl_param, b64_hex_key, _ = self._upload_encrypted(to_user_id, plain, media_type=UPLOAD_MEDIA_FILE)
        return self.client.send_items(
            to_user_id,
            context_token,
            [
                {
                    "type": ITEM_FILE,
                    "file_item": {
                        "media": {
                            "encrypt_query_param": dl_param,
                            "aes_key": b64_hex_key,
                            "encrypt_type": 1,
                        },
                        "file_name": clean_name,
                        "len": str(len(plain)),
                    },
                }
            ],
        )

    def send_image(self, to_user_id: str, context_token: str, image_path: str | pathlib.Path) -> dict:
        """Encrypt, upload to Weixin CDN, and send an ``ITEM_IMAGE`` (type=2) bubble."""
        p = pathlib.Path(image_path)
        plain = p.read_bytes()
        if not detect_image_mime(plain, p.name):
            raise ValueError(f"unsupported or non-image file for send_image: {p.name}")
        dl_param, b64_hex_key, enc_len = self._upload_encrypted(to_user_id, plain, media_type=UPLOAD_MEDIA_IMAGE)
        return self.client.send_items(
            to_user_id,
            context_token,
            [
                {
                    "type": ITEM_IMAGE,
                    "image_item": {
                        "media": {
                            "encrypt_query_param": dl_param,
                            "aes_key": b64_hex_key,
                            "encrypt_type": 1,
                        },
                        "mid_size": enc_len,
                    },
                }
            ],
        )


# ---------------------------------------------------------------------------
# Plain-Text Formatting, Two-Bubble Anti-Storm Splitter & Transport Loop
# ---------------------------------------------------------------------------

_MD_LINK_RE = re.compile(r"\[([^\]]+)\]\((https?://[^\s)]+)\)")
_MD_BOLD_RE = re.compile(r"\*\*(.+?)\*\*")
_MD_HEADING_RE = re.compile(r"^#{1,6}\s+(.+)$", re.MULTILINE)
_MD_FENCE_TAG_RE = re.compile(r"^```[a-zA-Z0-9_+-]*\s*$", re.MULTILINE)


def format_for_weixin(text: str) -> str:
    """Convert LLM Markdown into clean, readable plain text for WeChat bubbles."""
    out = (text or "").strip()
    if not out:
        return "(空回复)"
    out = _MD_LINK_RE.sub(r"\1 (\2)", out)
    out = _MD_HEADING_RE.sub(r"【\1】", out)
    out = _MD_BOLD_RE.sub(r"\1", out)
    out = _MD_FENCE_TAG_RE.sub("────────", out)
    out = out.replace("`", "")
    return out.strip()


def split_weixin_bubbles(text: str, limit: int = DEFAULT_MAX_MSG_CHARS) -> list[str]:
    """Split text into AT MOST 2 WeChat bubbles to prevent ``ret=-2, prepare failed``."""
    clean = (text or "").strip()
    if not clean:
        return ["(空回复)"]
    if len(clean) <= limit:
        return [clean]
    cut = clean.rfind("\n\n", 0, limit)
    if cut < limit // 2:
        cut = clean.rfind("\n", 0, limit)
    if cut < limit // 2:
        cut = limit
    first = clean[:cut].rstrip()
    rest = clean[cut:].lstrip()
    if len(rest) > limit:
        rest = rest[: max(1, limit - 8)].rstrip() + "\n…(截断)"
    return [first, rest] if rest else [first]


def _extract_inbound_text(raw_msg: dict) -> str:
    parts: list[str] = []
    for item in raw_msg.get("item_list") or []:
        if isinstance(item, dict) and item.get("type") == ITEM_TEXT:
            seg = str((item.get("text_item") or {}).get("text") or "")
            if seg:
                parts.append(seg)
    return "\n".join(parts)


class WeixinTransport:
    """Allowlist-first WeChat ClawBot transport wrapping `ILinkClient` & `WeixinStateStore`."""

    def __init__(
        self,
        client: ILinkClient,
        state: WeixinStateStore,
        *,
        allow_from: set[str] | list[str],
        default_to: str = "",
        max_msg_chars: int = DEFAULT_MAX_MSG_CHARS,
        push_budget: int = DEFAULT_PUSH_BUDGET,
        context_ttl_s: float = DEFAULT_CONTEXT_TTL_S,
        max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
        max_outbox_failures: int = 3,
        retry_backoff_s: float = 1.5,
        require_allowlist: bool = True,
        relogin_fn: Callable[[], None] | None = None,
        media_transfer: WeixinMediaTransfer | None = None,
    ):
        clean_allow = {str(u).strip() for u in (allow_from or []) if str(u).strip()}
        if require_allowlist and not clean_allow:
            raise ValueError("allow_from must contain at least one owner WeChat ID when require_allowlist=True")
        self.client = client
        self.state = state
        self.allow_from = clean_allow
        self.default_to = (default_to or "").strip() or (sorted(clean_allow)[0] if len(clean_allow) == 1 else "")
        self.max_msg_chars = max(200, int(max_msg_chars))
        self.push_budget = max(0, int(push_budget))
        self.context_ttl_s = float(context_ttl_s)
        self.max_outbox_failures = max(1, int(max_outbox_failures))
        self.retry_backoff_s = max(0.0, float(retry_backoff_s))
        self.relogin_fn = relogin_fn
        self._outbox_lock = threading.Lock()
        self.media = media_transfer or WeixinMediaTransfer(
            client,
            self.state.dir / "inbox",
            max_bytes=max_file_bytes,
        )

    def is_allowed(self, sender_id: str) -> bool:
        clean = (sender_id or "").strip()
        if not clean:
            return False
        if not self.allow_from:
            return True
        return clean in self.allow_from

    def _call_with_relogin(self, fn: Callable[[], dict]) -> dict:
        try:
            return fn()
        except TokenExpired:
            if self.relogin_fn is None:
                raise
            self.relogin_fn()
            return fn()

    def _send_chunk_safe(self, to_user_id: str, context_token: str, chunk: str) -> dict:
        try:
            return self._call_with_relogin(lambda: self.client.send_text(to_user_id, context_token, chunk))
        except PrepareFailed:
            # Single calm backoff on burst rate-limit without burning QR relogin
            if self.retry_backoff_s > 0:
                time.sleep(self.retry_backoff_s)
            return self.client.send_text(to_user_id, context_token, chunk)

    def poll_once(self, *, timeout_s: float = 42.0) -> list[WeixinInboundMsg]:
        """Execute one `getupdates` poll, persist cursor, and filter by `message_type == 1` & `allow_from`."""
        cursor, sync = self.state.get_cursor()
        data = self._call_with_relogin(lambda: self.client.get_updates(cursor, sync, timeout_s=timeout_s))
        new_cursor = str(data.get("get_updates_buf") if data.get("get_updates_buf") is not None else cursor)
        new_sync = str(data.get("sync_buf") if data.get("sync_buf") is not None else sync)
        if (new_cursor, new_sync) != (cursor, sync):
            self.state.set_cursor(new_cursor, new_sync)

        accepted: list[WeixinInboundMsg] = []
        now = time.time()
        for raw_m in data.get("msgs") or []:
            if not isinstance(raw_m, dict):
                continue
            # Filter out bot's own echo messages (message_type == 2)
            if raw_m.get("message_type") != MSG_TYPE_INBOUND:
                continue
            sender = str(raw_m.get("from_user_id") or "").strip()
            # Pre-side-effect allowlist check: never record context_token or touch CDN for strangers
            if not self.is_allowed(sender):
                continue
            ctx_tok = str(raw_m.get("context_token") or "").strip()
            if ctx_tok:
                self.state.remember_context(sender, ctx_tok, ts=now)
            accepted.append(
                WeixinInboundMsg(
                    sender_id=sender,
                    text=_extract_inbound_text(raw_m).strip(),
                    context_token=ctx_tok,
                    raw=raw_m,
                    media_items=extract_media_items(raw_m),
                )
            )
        return accepted

    def poll_forever(
        self,
        *,
        stop_event: threading.Event | None = None,
        poll_timeout_s: float = 42.0,
        error_backoff_s: float = 3.0,
    ) -> Iterator[WeixinInboundMsg]:
        stop = stop_event or threading.Event()
        while not stop.is_set():
            try:
                for msg in self.poll_once(timeout_s=poll_timeout_s):
                    yield msg
            except TokenExpired:
                raise
            except Exception as exc:
                print(f"[weixin_transport] poll warning: {exc}", file=sys.stderr, flush=True)
                if stop.wait(max(0.1, float(error_backoff_s))):
                    break

    def reply(self, msg: WeixinInboundMsg, text: str, *, format_markdown: bool = True) -> list[dict]:
        rendered = format_for_weixin(text) if format_markdown else (text or "(空回复)")
        bubbles = split_weixin_bubbles(rendered, limit=self.max_msg_chars)
        receipts = []
        for chunk in bubbles:
            receipts.append(self._send_chunk_safe(msg.sender_id, msg.context_token, chunk))
        return receipts

    def reply_file(self, msg: WeixinInboundMsg, file_path: str | pathlib.Path, *, display_name: str | None = None) -> dict:
        return self._call_with_relogin(
            lambda: self.media.send_file(msg.sender_id, msg.context_token, file_path, display_name=display_name)
        )

    def reply_image(self, msg: WeixinInboundMsg, image_path: str | pathlib.Path) -> dict:
        return self._call_with_relogin(
            lambda: self.media.send_image(msg.sender_id, msg.context_token, image_path)
        )

    def push(
        self,
        text: str,
        *,
        to_user_id: str | None = None,
        format_markdown: bool = True,
        now_ts: float | None = None,
    ) -> bool:
        target = (to_user_id or self.default_to or "").strip()
        if not target or not self.is_allowed(target):
            return False
        if self.state.push_count_today() >= self.push_budget:
            return False
        ctx_tok = self.state.get_context(target, max_age_s=self.context_ttl_s, now_ts=now_ts)
        if not ctx_tok:
            return False
        rendered = format_for_weixin(text) if format_markdown else (text or "(空回复)")
        for chunk in split_weixin_bubbles(rendered, limit=self.max_msg_chars):
            self._send_chunk_safe(target, ctx_tok, chunk)
        self.state.bump_push_count()
        return True

    def drain_outbox(self, *, now_ts: float | None = None) -> int:
        """Deliver queued files under ``state_dir/outbox`` within ``push_budget``.

        Tracks partially sent bubbles in-place so Bubble 1 is never resent if Bubble 2
        fails, and quarantines items into ``outbox/.failed/`` once consecutive send
        failures reach ``max_outbox_failures`` to prevent head-of-line blocking.
        """
        with self._outbox_lock:
            outbox = self.state.dir / "outbox"
            if not outbox.is_dir():
                return 0
            delivered = 0
            for p in sorted(outbox.iterdir()):
                if not p.is_file() or p.name.startswith("."):
                    continue
                obj: dict = {}
                try:
                    if p.suffix.lower() == ".json":
                        raw_obj = json.loads(p.read_text(encoding="utf-8"))
                        if isinstance(raw_obj, dict):
                            obj = raw_obj
                        to_uid = str(obj.get("to") or "").strip() or None
                        body = str(obj.get("text") or "").strip()
                        saved_bubbles = obj.get("bubbles")
                    else:
                        to_uid = None
                        body = p.read_text(encoding="utf-8", errors="replace").strip()
                        saved_bubbles = None
                except (OSError, json.JSONDecodeError):
                    continue

                file_path = str(obj.get("file_path") or "").strip() if isinstance(obj, dict) else ""
                image_path = str(obj.get("image_path") or "").strip() if isinstance(obj, dict) else ""

                if isinstance(saved_bubbles, list) and all(isinstance(b, str) and b.strip() for b in saved_bubbles):
                    bubbles = list(saved_bubbles)
                elif body:
                    bubbles = split_weixin_bubbles(format_for_weixin(body), limit=self.max_msg_chars)
                elif file_path or image_path:
                    bubbles = []
                else:
                    p.unlink(missing_ok=True)
                    continue

                target = (to_uid or self.default_to or "").strip()
                if not target or not self.is_allowed(target):
                    # Quarantine undeliverable/disallowed recipient item instead of blocking valid items behind it
                    failed_dir = outbox / ".failed"
                    failed_dir.mkdir(parents=True, exist_ok=True)
                    try:
                        os.chmod(failed_dir, 0o700)
                    except OSError:
                        pass
                    quarantined = {
                        "to": to_uid or "",
                        "text": "\n\n".join(bubbles),
                        "bubbles": bubbles,
                        "failures": int(obj.get("failures") or 0) + 1,
                        "last_error": "recipient_not_allowed",
                        "created_at": obj.get("created_at", time.time()),
                    }
                    if image_path:
                        quarantined["image_path"] = image_path
                    if file_path:
                        quarantined["file_path"] = file_path
                    dest = failed_dir / (p.name if p.suffix.lower() == ".json" else f"{p.stem}.json")
                    _atomic_write_json(dest, quarantined, mode=0o600)
                    p.unlink(missing_ok=True)
                    continue
                if self.state.push_count_today() >= self.push_budget:
                    break
                ctx_tok = self.state.get_context(target, max_age_s=self.context_ttl_s, now_ts=now_ts)
                if not ctx_tok:
                    break

                sent_idx = 0
                rem_image = image_path
                rem_file = file_path
                try:
                    for idx, chunk in enumerate(bubbles):
                        self._send_chunk_safe(target, ctx_tok, chunk)
                        sent_idx = idx + 1
                    if rem_image:
                        if not pathlib.Path(rem_image).is_file():
                            raise ILinkError(f"missing outbound image_path: {rem_image}")
                        self._call_with_relogin(lambda: self.media.send_image(target, ctx_tok, rem_image))
                        rem_image = ""
                    if rem_file:
                        if not pathlib.Path(rem_file).is_file():
                            raise ILinkError(f"missing outbound file_path: {rem_file}")
                        self._call_with_relogin(lambda: self.media.send_file(target, ctx_tok, rem_file))
                        rem_file = ""
                    self.state.bump_push_count()
                    p.unlink(missing_ok=True)
                    delivered += 1
                except TokenExpired:
                    if sent_idx > 0 or rem_image != image_path or rem_file != file_path:
                        rem = bubbles[sent_idx:]
                        updated = {
                            "to": to_uid or "",
                            "text": "\n\n".join(rem),
                            "bubbles": rem,
                            "failures": int(obj.get("failures") or 0),
                            "created_at": obj.get("created_at", time.time()),
                        }
                        if rem_image:
                            updated["image_path"] = rem_image
                        if rem_file:
                            updated["file_path"] = rem_file
                        if p.suffix.lower() == ".json":
                            _atomic_write_json(p, updated, mode=0o600)
                        else:
                            _atomic_write_json(p.with_suffix(".json"), updated, mode=0o600)
                            p.unlink(missing_ok=True)
                    raise
                except (ILinkError, OSError, ValueError) as exc:
                    rem = bubbles[sent_idx:]
                    failures = int(obj.get("failures") or 0) + 1
                    updated = {
                        "to": to_uid or "",
                        "text": "\n\n".join(rem),
                        "bubbles": rem,
                        "failures": failures,
                        "last_error": str(exc)[:200],
                        "created_at": obj.get("created_at", time.time()),
                    }
                    if rem_image:
                        updated["image_path"] = rem_image
                    if rem_file:
                        updated["file_path"] = rem_file
                    if failures >= self.max_outbox_failures:
                        failed_dir = outbox / ".failed"
                        failed_dir.mkdir(parents=True, exist_ok=True)
                        try:
                            os.chmod(failed_dir, 0o700)
                        except OSError:
                            pass
                        dest = failed_dir / (p.name if p.suffix.lower() == ".json" else f"{p.stem}.json")
                        _atomic_write_json(dest, updated, mode=0o600)
                        p.unlink(missing_ok=True)
                        continue
                    if p.suffix.lower() == ".json":
                        _atomic_write_json(p, updated, mode=0o600)
                    else:
                        _atomic_write_json(p.with_suffix(".json"), updated, mode=0o600)
                        p.unlink(missing_ok=True)
                    break
            return delivered


# ---------------------------------------------------------------------------
# Remote Brain HTTPS Bridge Client (edge transport -> central WagtailBrain)
# ---------------------------------------------------------------------------


class RemoteBrainHTTPBackend:
    """Stdlib HTTPS client forwarding WeChat turns from an edge host to central WagtailBrain."""

    def __init__(
        self,
        endpoint_url: str,
        token: str,
        *,
        ca_cert: str | pathlib.Path | None = None,
        timeout_s: float = 95.0,
        session_prefix: str = "wx",
    ):
        clean_url = (endpoint_url or "").strip().rstrip("/")
        parsed = urllib.parse.urlparse(clean_url)
        if parsed.scheme not in ("https", "http") or not parsed.hostname:
            raise ValueError(f"invalid Brain endpoint_url: {endpoint_url!r}")
        if parsed.scheme == "http" and parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
            raise ValueError("RemoteBrainHTTPBackend refuses plaintext http:// to non-loopback host")
        clean_tok = (token or "").strip()
        if not clean_tok:
            raise ValueError("RemoteBrainHTTPBackend requires non-empty auth token")
        self.endpoint_url = clean_url
        self._token = clean_tok
        self.timeout_s = float(timeout_s)
        self.session_prefix = session_prefix
        self._opener = _build_http_opener(prefer_ipv4=False, allow_redirects=False, ca_cert=ca_cert)

    def handle_inbound(
        self,
        msg: WeixinInboundMsg,
        *,
        attachments: list[dict] | None = None,
    ) -> str:
        sid_hash = hashlib.sha256(msg.sender_id.encode("utf-8")).hexdigest()[:12]
        payload: dict = {
            "channel": "weixin",
            "session_id": f"{self.session_prefix}-{sid_hash}",
            "sender_id": msg.sender_id,
            "text": msg.text,
        }
        if attachments:
            payload["attachments"] = attachments
        req = urllib.request.Request(
            f"{self.endpoint_url}/api/v1/channel/turn",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self._token}",
            },
            method="POST",
        )
        try:
            with self._opener.open(req, timeout=self.timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = ""
            try:
                body = exc.read().decode("utf-8", errors="ignore")[:240]
            except OSError:
                pass
            finally:
                try:
                    exc.close()
                except OSError:
                    pass
            raise RuntimeError(f"remote brain HTTP {exc.code}: {body.replace(self._token, '<REDACTED>')}") from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(f"remote brain unreachable: {str(exc).replace(self._token, '<REDACTED>')}") from None
        return str(data.get("reply") or data.get("text") or "(空回复)")

    def _request_outbox(self, payload: dict) -> dict | None:
        req = urllib.request.Request(
            f"{self.endpoint_url}/api/v1/channel/outbox/pull",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self._token}",
            },
            method="POST",
        )
        try:
            with self._opener.open(req, timeout=min(self.timeout_s, 15.0)) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError):
            return None
        return data if isinstance(data, dict) and data.get("ok") is True else None

    def pull_outbox(self, *, limit: int = 10) -> list[dict]:
        """Legacy destructive pull, kept for existing callers."""
        data = self._request_outbox({"channel": "weixin", "limit": int(limit)})
        items = data.get("items") if data else None
        return [x for x in items if isinstance(x, dict)] if isinstance(items, list) else []

    def transfer_outbox(self, state: WeixinStateStore, *, limit: int = 10) -> int:
        """Restart-safe central-to-local transfer when both endpoints support v1.

        A staged item becomes deliverable only after the core confirms its
        acknowledgement. A lost response leaves staging intact for retry.
        """
        staged = state.pending_relay_ids()[:100]
        data = self._request_outbox({"channel": "weixin", "limit": int(limit),
                                     "handoff_version": 1, "ack_ids": staged})
        if data is None:
            return 0
        items = data.get("items")
        if not isinstance(items, list):
            return 0
        enqueued = 0
        if data.get("handoff_version") == 1:
            acked = data.get("acked_ids")
            if not isinstance(acked, list) or any(not isinstance(i, str) for i in acked):
                return 0
            confirmed = set(acked)
            for relay_id in staged:
                if relay_id in confirmed:
                    enqueued += int(state.promote_relay_item(relay_id))
            for item in items:
                if not isinstance(item, dict):
                    continue
                relay_id = item.get("relay_id")
                if isinstance(relay_id, str) and relay_id in confirmed:
                    continue
                state.stage_relay_item(item)
            return enqueued

        # Older cores consume on pull; preserve their existing behavior but
        # never promote outstanding v1 staging on an unversioned response.
        for item in items:
            if not isinstance(item, dict):
                continue
            text = str(item.get("text") or "").strip()
            file_path = str(item.get("file_path") or "").strip()
            image_path = str(item.get("image_path") or "").strip()
            if text or file_path or image_path:
                state.enqueue_outbox(text, to_user_id=str(item.get("to") or "").strip(),
                                     file_path=file_path, image_path=image_path)
                enqueued += 1
        return enqueued


# ---------------------------------------------------------------------------
# CLI Inspection & Outbox Helper
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Wagtail WeChat ClawBot (iLink) Transport Utility")
    parser.add_argument("--token-file", required=True, help="Path to .ilink_token.json (0600)")
    parser.add_argument("--state-dir", required=True, help="Directory holding cursor.json / context_tokens.json")
    parser.add_argument("--allow-from", default="", help="Comma-separated allowlisted WeChat IDs")
    parser.add_argument("--login", action="store_true", help="Run interactive QR login and write --token-file")
    parser.add_argument("--check", action="store_true", help="Verify local token/state metadata without modifying cursor")
    parser.add_argument("--online-probe", action="store_true", help="With --check, run a short read-only getupdates liveness probe")
    parser.add_argument("--enqueue-outbox", help="Queue a proactive message into state-dir/outbox (never calls iLink directly)")
    args = parser.parse_args(argv)

    state = WeixinStateStore(args.state_dir)
    if args.login:
        ILinkClient.qr_login(args.token_file)
        return 0

    if args.enqueue_outbox:
        queued = state.enqueue_outbox(args.enqueue_outbox)
        print(json.dumps({"ok": True, "queued_file": str(queued)}, ensure_ascii=False))
        return 0

    if args.check:
        client = ILinkClient.from_token_file(args.token_file)
        cur, sync = state.get_cursor()
        info: dict = {
            "ok": True,
            "base_url": client.base_url,
            "first_login": client.first_login,
            "has_cursor": bool(cur or sync),
        }
        if args.online_probe:
            with state.acquire_single_owner_lock():
                try:
                    res = client.get_updates(cur, sync, timeout_s=5.0)
                    info["probe"] = "responded"
                    info["ret"] = res.get("ret")
                    info["pending_msgs"] = len(res.get("msgs") or [])
                except TokenExpired:
                    info["ok"] = False
                    info["probe"] = "token_expired"
                except ILinkError as exc:
                    if "timed out" in str(exc).lower():
                        info["probe"] = "long_poll_holding_valid"
                    else:
                        info["ok"] = False
                        info["probe"] = str(exc)
        print(json.dumps(info, ensure_ascii=False, indent=2))
        return 0 if info["ok"] else 1

    parser.error("specify one of --check, --login, or --enqueue-outbox")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
