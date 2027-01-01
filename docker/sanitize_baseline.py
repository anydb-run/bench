#!/usr/bin/env python3
"""Scan and sanitize competitor baseline JSON/Markdown artifacts before commit.

Enforces the Step 5 sanitization & formatting rules:
  1. Reject real IPv4/IPv6 addresses outside loopback and RFC 5737 / RFC 3849 docs ranges.
  2. Reject passwords, tokens, AK/SK, cloud access keys, URL credentials, and internal prefixed tokens.
  3. Reject private email addresses (`user@domain.tld`).
  4. Reject Markdown bold (`**...**` / `__...__`) outside code spans/blocks.
  5. Reject common English subtitles in Chinese Markdown documents.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable

ALLOWED_IPV4_NETS = (
    ipaddress.IPv4Network("127.0.0.0/8"),     # Loopback
    ipaddress.IPv4Network("192.0.2.0/24"),    # RFC 5737 TEST-NET-1
    ipaddress.IPv4Network("198.51.100.0/24"), # RFC 5737 TEST-NET-2
    ipaddress.IPv4Network("203.0.113.0/24"),  # RFC 5737 TEST-NET-3
)

ALLOWED_IPV6_NETS = (
    ipaddress.IPv6Network("::1/128"),         # Loopback
    ipaddress.IPv6Network("2001:db8::/32"),   # RFC 3849 documentation prefix
)

_IPV4_RE = re.compile(
    r"(?<![\w.])(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}"
    r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(?![\w.])"
)
_IPV6_RE = re.compile(
    r"(?<![:\w])(?:"
    r"(?:[0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}|"
    r"(?:[0-9a-fA-F]{1,4}:)+:(?:[0-9a-fA-F]{1,4}:)*[0-9a-fA-F]{0,4}|"
    r"::(?:[0-9a-fA-F]{1,4}:)*[0-9a-fA-F]{0,4}"
    r")(?![:\w])"
)
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_ADB1_TOKEN_RE = re.compile(r"\b" + "adb" + r"1\.[A-Za-z0-9._~+/=-]+")
_CLOUD_KEY_RE = re.compile(r"\b(?:AKIA|ASIA|LTAI|ABIA|ACCA)[0-9A-Za-z]{12,}\b")
_PREFIXED_TOKEN_RE = re.compile(
    r"\b(?:sk-[A-Za-z0-9_-]{16,}|ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|"
    r"xox[baprs]-[A-Za-z0-9-]+|"
    r"eyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{8,})\b"
)
_BEARER_RE = re.compile(r"(?i)\b(Bearer|Basic)\s+(?!\[REDACTED\b)([A-Za-z0-9._~+/=-]{8,})")
_URL_CRED_RE = re.compile(
    r"(?i)((?:https?|postgres(?:ql)?|mysql|redis|valkey|s3)://)([^:/@\s]+)(?::([^/@\s]+))?@"
)
_KV_SECRET_RE = re.compile(
    r"""(?i)(?:^|[\s,{(\["'])["']?(password|passwd|pwd|token|secret|api_key|apikey|access_key|secret_key|private_key|auth_token|ak|sk)["']?(\s*[:=]\s*)["']?([^"',;\s}\]]+)"""
)

_SAFE_SECRET_PLACEHOLDERS = {
    "[redacted]",
    "[redacted_key]",
    "[redacted_token]",
    "[redacted_secret]",
    "null",
    "none",
    "true",
    "false",
    "<redacted>",
}

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
_MD_BOLD_AST_RE = re.compile(r"(?<!\*)\*\*(?!\s)(?:[^*\n]|\*(?!\*))+?(?<!\s)\*\*(?!\*)")
_MD_BOLD_UND_RE = re.compile(r"(?<![\w_])__(?!\s)(?:[^_\n]|_(?!_))+?(?<!\s)__(?![\w_])")
_MD_HEADING_RE = re.compile(r"^\s{0,3}(#{1,6})\s+(.+?)\s*#*\s*$")
_PAREN_EN_RE = re.compile(r"[(\uff08]\s*([A-Za-z][A-Za-z0-9\s,&/:_-]*)\s*[)\uff09]")
_SEP_EN_RE = re.compile(r"(?:/|\uff5c|\||—|–|-|:|\uff1a)\s*([A-Z][A-Za-z0-9\s,&/-]{2,})\s*$")
_PURE_EN_HEADING_RE = re.compile(r"^[A-Za-z][A-Za-z0-9\s,&/:()_-]*$")

_SUBTITLE_TERMS = {
    "abstract",
    "analysis",
    "appendix",
    "architecture",
    "background",
    "baseline",
    "benchmark",
    "benchmarks",
    "checklist",
    "comparison",
    "conclusion",
    "config",
    "configuration",
    "deployment",
    "design",
    "details",
    "discussion",
    "environment",
    "findings",
    "implementation",
    "index",
    "introduction",
    "methodology",
    "metrics",
    "notes",
    "overview",
    "performance",
    "prerequisites",
    "profile",
    "profiles",
    "quickstart",
    "references",
    "report",
    "results",
    "review",
    "roadmap",
    "security",
    "specifications",
    "summary",
    "targets",
    "troubleshooting",
    "usage",
    "validation",
    "verification",
}

SCAN_EXTENSIONS = {".json", ".md", ".mdt", ".txt", ".yaml", ".yml", ".toml"}


@dataclass
class Finding:
    path: str
    line: int
    rule: str
    message: str
    snippet: str


def _is_redacted_url_part(val: str) -> bool:
    low = val.lower()
    return low == "***" or (low.startswith("[redacted") and low.endswith("]"))


def _mask_token(val: str) -> str:
    if len(val) <= 6:
        return "***"
    return f"{val[:3]}...{val[-2:]}"


def _is_allowed_ipv4(text: str) -> bool:
    try:
        addr = ipaddress.IPv4Address(text)
    except ValueError:
        return True
    return any(addr in net for net in ALLOWED_IPV4_NETS)


def _is_allowed_ipv6(text: str) -> bool:
    try:
        addr = ipaddress.IPv6Address(text)
    except ValueError:
        return True
    return any(addr in net for net in ALLOWED_IPV6_NETS)


def _strip_markdown_code(lines: list[str]) -> list[str]:
    """Return lines with fenced code blocks and inline code spans blanked out."""
    out: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    for line in lines:
        stripped = line.lstrip()
        if not in_fence:
            m = re.match(r"^(`{3,}|~{3,})", stripped)
            if m:
                in_fence = True
                fence_char = m.group(1)[0]
                fence_len = len(m.group(1))
                out.append("")
                continue
        else:
            m = re.match(rf"^{re.escape(fence_char)}{{{fence_len},}}\s*$", stripped)
            if m:
                in_fence = False
                fence_char = ""
                fence_len = 0
            out.append("")
            continue
        # Blank out inline backtick code spans while keeping line structure.
        cleaned = re.sub(r"`[^`\n]+`", " ", line)
        out.append(cleaned)
    return out


def _looks_like_english_subtitle(text: str) -> bool:
    cleaned = text.strip().strip("*_`> ").strip()
    if not cleaned or _CJK_RE.search(cleaned):
        return False
    words = re.findall(r"[A-Za-z]+", cleaned)
    if not words:
        return False
    if len(words) >= 2:
        return True
    return words[0].lower() in _SUBTITLE_TERMS


def scan_text(text: str, path: str = "<memory>", suffix: str | None = None) -> list[Finding]:
    """Scan text for sensitive leaks and Chinese Markdown formatting violations."""
    findings: list[Finding] = []
    ext = (suffix if suffix is not None else Path(path).suffix).lower()

    if ext == ".json":
        try:
            json.loads(text)
        except json.JSONDecodeError as exc:
            findings.append(
                Finding(
                    path=path,
                    line=exc.lineno,
                    rule="invalid_json",
                    message=f"invalid JSON: {exc.msg}",
                    snippet=f"col {exc.colno}",
                )
            )

    lines = text.splitlines()
    for lineno, line in enumerate(lines, start=1):
        for m in _IPV4_RE.finditer(line):
            ip_str = m.group(0)
            if not _is_allowed_ipv4(ip_str):
                findings.append(
                    Finding(
                        path=path,
                        line=lineno,
                        rule="real_ipv4",
                        message="non-loopback/non-RFC5737 IPv4 address is forbidden",
                        snippet=_mask_token(ip_str),
                    )
                )

        for m in _IPV6_RE.finditer(line):
            ip_str = m.group(0)
            if not _is_allowed_ipv6(ip_str):
                findings.append(
                    Finding(
                        path=path,
                        line=lineno,
                        rule="real_ipv6",
                        message="non-loopback/non-RFC3849 IPv6 address is forbidden",
                        snippet=_mask_token(ip_str),
                    )
                )

        for m in _EMAIL_RE.finditer(line):
            findings.append(
                Finding(
                    path=path,
                    line=lineno,
                    rule="private_email",
                    message="email address is forbidden in baseline artifacts",
                    snippet=_mask_token(m.group(0)),
                )
            )

        for m in _ADB1_TOKEN_RE.finditer(line):
            findings.append(
                Finding(
                    path=path,
                    line=lineno,
                    rule="adb1_token",
                    message="adb" + "1. token is forbidden",
                    snippet=_mask_token(m.group(0)),
                )
            )

        for m in _CLOUD_KEY_RE.finditer(line):
            findings.append(
                Finding(
                    path=path,
                    line=lineno,
                    rule="cloud_key",
                    message="cloud access key (AK/SK) is forbidden",
                    snippet=_mask_token(m.group(0)),
                )
            )

        for m in _PREFIXED_TOKEN_RE.finditer(line):
            findings.append(
                Finding(
                    path=path,
                    line=lineno,
                    rule="secret_token",
                    message="prefixed secret/JWT token is forbidden",
                    snippet=_mask_token(m.group(0)),
                )
            )

        for m in _BEARER_RE.finditer(line):
            findings.append(
                Finding(
                    path=path,
                    line=lineno,
                    rule="auth_header_secret",
                    message=f"{m.group(1)} credential is forbidden",
                    snippet=_mask_token(m.group(2)),
                )
            )

        for m in _URL_CRED_RE.finditer(line):
            user = m.group(2)
            password = m.group(3)
            user_ok = _is_redacted_url_part(user)
            pass_ok = password is None or _is_redacted_url_part(password)
            if not (user_ok and pass_ok):
                findings.append(
                    Finding(
                        path=path,
                        line=lineno,
                        rule="url_credential",
                        message="URL embedded user/password credential is forbidden",
                        snippet=f"{m.group(1)}***@",
                    )
                )

        for m in _KV_SECRET_RE.finditer(line):
            key = m.group(1)
            val = m.group(3)
            if val.lower() not in _SAFE_SECRET_PLACEHOLDERS and not val.startswith("[REDACTED"):
                findings.append(
                    Finding(
                        path=path,
                        line=lineno,
                        rule="kv_secret",
                        message=f"unredacted secret field '{key}' is forbidden",
                        snippet=f"{key}={_mask_token(val)}",
                    )
                )

    if ext in {".md", ".mdt"}:
        md_lines = _strip_markdown_code(lines)
        has_cjk = bool(_CJK_RE.search("\n".join(md_lines)))
        prev_was_cjk_heading = False
        for lineno, line in enumerate(md_lines, start=1):
            if _MD_BOLD_AST_RE.search(line) or _MD_BOLD_UND_RE.search(line):
                findings.append(
                    Finding(
                        path=path,
                        line=lineno,
                        rule="md_bold",
                        message="Markdown bold (** / __) is forbidden",
                        snippet=line.strip()[:80],
                    )
                )

            if not has_cjk:
                continue

            hm = _MD_HEADING_RE.match(line)
            if hm:
                heading_body = hm.group(2).strip()
                if _CJK_RE.search(heading_body):
                    subtitle_hit = False
                    for pm in _PAREN_EN_RE.finditer(heading_body):
                        if _looks_like_english_subtitle(pm.group(1)):
                            subtitle_hit = True
                            break
                    if not subtitle_hit:
                        sm = _SEP_EN_RE.search(heading_body)
                        if sm and _looks_like_english_subtitle(sm.group(1)):
                            subtitle_hit = True
                    if subtitle_hit:
                        findings.append(
                            Finding(
                                path=path,
                                line=lineno,
                                rule="cn_md_english_subtitle",
                                message="English subtitle in Chinese Markdown heading is forbidden",
                                snippet=line.strip()[:80],
                            )
                        )
                    prev_was_cjk_heading = True
                    continue

                if _PURE_EN_HEADING_RE.match(heading_body) and _looks_like_english_subtitle(heading_body):
                    findings.append(
                        Finding(
                            path=path,
                            line=lineno,
                            rule="cn_md_english_subtitle",
                            message="English subtitle heading in Chinese Markdown is forbidden",
                            snippet=line.strip()[:80],
                        )
                    )
                prev_was_cjk_heading = False
                continue

            if prev_was_cjk_heading:
                stripped = line.strip()
                if not stripped:
                    continue
                is_list_or_struct = bool(re.match(r"^(?:[-*+]\s|\d+\.\s|\||\[|!\[|<)", stripped))
                if not is_list_or_struct and _looks_like_english_subtitle(stripped):
                    findings.append(
                        Finding(
                            path=path,
                            line=lineno,
                            rule="cn_md_english_subtitle",
                            message="standalone English subtitle under Chinese heading is forbidden",
                            snippet=stripped[:80],
                        )
                    )
                prev_was_cjk_heading = False

    return findings


def sanitize_text(text: str) -> str:
    """Redact IPv4/IPv6 (non-loopback/non-RFC5737), emails, tokens, and secrets in text."""
    text = _URL_CRED_RE.sub(r"\1[REDACTED]@", text)
    text = _KV_SECRET_RE.sub(
        lambda m: (
            m.group(0)
            if m.group(3).lower() in _SAFE_SECRET_PLACEHOLDERS or m.group(3).startswith("[REDACTED")
            else m.group(0)[: m.start(3) - m.start(0)] + "[REDACTED]"
        ),
        text,
    )
    text = _BEARER_RE.sub(r"\1 [REDACTED]", text)
    text = _ADB1_TOKEN_RE.sub("[REDACTED_TOKEN]", text)
    text = _CLOUD_KEY_RE.sub("[REDACTED_KEY]", text)
    text = _PREFIXED_TOKEN_RE.sub("[REDACTED_TOKEN]", text)
    text = _EMAIL_RE.sub("[REDACTED_EMAIL]", text)
    text = _IPV4_RE.sub(lambda m: m.group(0) if _is_allowed_ipv4(m.group(0)) else "[REDACTED_IP]", text)
    text = _IPV6_RE.sub(lambda m: m.group(0) if _is_allowed_ipv6(m.group(0)) else "[REDACTED_IP]", text)
    return text


def iter_target_files(paths: Iterable[Path]) -> list[Path]:
    files: list[Path] = []
    for p in paths:
        if p.is_file():
            files.append(p)
        elif p.is_dir():
            for child in sorted(p.rglob("*")):
                if any(part.startswith(".") for part in child.parts):
                    continue
                if child.is_file() and child.suffix.lower() in SCAN_EXTENSIONS:
                    files.append(child)
    return files


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="sanitize_baseline.py",
        description="Validate and sanitize competitor baseline JSON/Markdown reports.",
    )
    parser.add_argument("paths", nargs="+", help="Files or directories to scan")
    parser.add_argument("--sanitize", action="store_true", help="Redact sensitive values before checking")
    parser.add_argument("--in-place", action="store_true", help="Write sanitized output back to file (requires --sanitize)")
    parser.add_argument("--json", action="store_true", help="Emit JSON report to stdout")
    args = parser.parse_args(argv)

    if args.in_place and not args.sanitize:
        parser.error("--in-place requires --sanitize")

    input_paths = [Path(p) for p in args.paths]
    missing = [str(p) for p in input_paths if not p.exists()]
    if missing:
        sys.stderr.write(f"sanitize_baseline.py: path not found: {', '.join(missing)}\n")
        return 2

    files = iter_target_files(input_paths)
    if not files:
        sys.stderr.write("sanitize_baseline.py: no target files found\n")
        return 2

    all_findings: list[Finding] = []
    for file_path in files:
        content = file_path.read_text(encoding="utf-8")
        if args.sanitize:
            content = sanitize_text(content)
            if args.in_place:
                file_path.write_text(content, encoding="utf-8")
            elif len(files) == 1 and not args.json:
                sys.stdout.write(content)
        all_findings.extend(scan_text(content, path=str(file_path), suffix=file_path.suffix))

    if args.json:
        payload = {
            "passed": len(all_findings) == 0,
            "files_scanned": len(files),
            "violation_count": len(all_findings),
            "violations": [asdict(f) for f in all_findings],
        }
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    elif all_findings:
        for f in all_findings:
            sys.stderr.write(f"{f.path}:{f.line}: [{f.rule}] {f.message} ({f.snippet})\n")
    elif not args.sanitize or args.in_place or len(files) > 1:
        print(f"sanitize_baseline.py: OK ({len(files)} file(s) clean)")

    return 0 if not all_findings else 1


if __name__ == "__main__":
    sys.exit(main())
