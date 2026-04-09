#!/usr/bin/env python3
"""
Q Developer Chat - Auto-authenticating CLI test script.

Automatically finds your Bearer token from:
  1. --token / --token-file (explicit)
  2. Q_ACCESS_TOKEN environment variable
  3. Q Developer CLI's local SQLite database (same token the CLI uses)

Then sends a prompt to the GenerateAssistantResponse API and streams the response.

Requirements:
  pip install requests

Usage:
  python scripts/q_chat.py "What is Amazon S3?"
  python scripts/q_chat.py "Explain VPC peering" --region eu-central-1
  python scripts/q_chat.py --token "manual-token" "Hello"
  python scripts/q_chat.py --interactive
"""

import argparse
import json
import os
import platform
import sqlite3
import struct
import sys
from datetime import datetime, timezone
from pathlib import Path


# ─── Configuration ───────────────────────────────────────────────────────────

ENDPOINTS = {
    "us-east-1": "https://q.us-east-1.amazonaws.com/",
    "eu-central-1": "https://q.eu-central-1.amazonaws.com/",
}

TARGET = "AmazonCodeWhispererStreamingService.GenerateAssistantResponse"
DB_SECRET_KEY = "kirocli:odic:token"


# ─── Token Resolution ────────────────────────────────────────────────────────

def get_q_database_path():
    """Get the path to the Q Developer CLI's SQLite database."""
    system = platform.system()
    if system == "Darwin":
        base = Path.home() / "Library" / "Application Support"
    elif system == "Linux":
        base = Path(os.environ.get("XDG_DATA_HOME", Path.home() / ".local" / "share"))
    elif system == "Windows":
        base = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData" / "Local"))
    else:
        return None
    return base / "kiro-cli" / "data.sqlite3"


def load_token_from_db():
    """Load the access token from Q Developer CLI's SQLite database."""
    db_path = get_q_database_path()
    if not db_path or not db_path.exists():
        return None

    try:
        conn = sqlite3.connect(str(db_path))
        cursor = conn.cursor()
        cursor.execute("SELECT value FROM auth_kv WHERE key = ?", (DB_SECRET_KEY,))
        row = cursor.fetchone()
        conn.close()

        if not row:
            return None

        token_data = json.loads(row[0])
        if not token_data:
            return None

        access_token = token_data.get("access_token")
        expires_at = token_data.get("expires_at")
        start_url = token_data.get("start_url")
        region = token_data.get("region")

        # Check expiry
        if expires_at:
            try:
                exp = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
                now = datetime.now(timezone.utc)
                if exp < now:
                    print(f"  WARNING: Token expired at {expires_at}", file=sys.stderr)
                    print(f"  Run 'q login' to refresh your token.", file=sys.stderr)
                    return None
                remaining = exp - now
                mins = int(remaining.total_seconds() / 60)
                print(f"  Token expires in {mins} minutes", file=sys.stderr)
            except (ValueError, TypeError):
                pass

        if start_url:
            print(f"  Start URL: {start_url}", file=sys.stderr)
        if region:
            print(f"  SSO Region: {region}", file=sys.stderr)

        return access_token

    except (sqlite3.Error, json.JSONDecodeError, KeyError) as e:
        print(f"  Failed to read Q CLI database: {e}", file=sys.stderr)
        return None


def load_token_from_file(path):
    """Load token from a JSON file."""
    try:
        with open(path, "r") as f:
            data = json.load(f)
        token = data.get("access_token")
        if token:
            print(f"  Loaded from file: {path}", file=sys.stderr)
            return token
    except (FileNotFoundError, json.JSONDecodeError) as e:
        print(f"  Failed to read {path}: {e}", file=sys.stderr)
    return None


def resolve_token(args):
    """
    Resolve the access token using this priority:
      1. --token flag (explicit)
      2. --token-file flag
      3. Q_ACCESS_TOKEN environment variable
      4. Q Developer CLI's SQLite database
    """
    print("Resolving credentials...", file=sys.stderr)

    # 1. Explicit token
    if args.token:
        print(f"  Using --token flag", file=sys.stderr)
        return args.token

    # 2. Token file
    if args.token_file:
        token = load_token_from_file(args.token_file)
        if token:
            return token

    # 3. Environment variable
    env_token = os.environ.get("Q_ACCESS_TOKEN")
    if env_token:
        print(f"  Using Q_ACCESS_TOKEN env var", file=sys.stderr)
        return env_token

    # 4. Q CLI database (auto-detect)
    db_path = get_q_database_path()
    if db_path and db_path.exists():
        print(f"  Found Q CLI database: {db_path}", file=sys.stderr)
        token = load_token_from_db()
        if token:
            return token

    # Nothing found
    print("\nERROR: No credentials found.", file=sys.stderr)
    print("", file=sys.stderr)
    print("Options:", file=sys.stderr)
    print("  1. Log in with Q CLI:    q login", file=sys.stderr)
    print("  2. Set env variable:     export Q_ACCESS_TOKEN='your-token'", file=sys.stderr)
    print("  3. Use --token flag:     --token 'your-token'", file=sys.stderr)
    print("  4. Use --token-file:     --token-file path/to/auth.json", file=sys.stderr)
    sys.exit(1)


# ─── API Request ──────────────────────────────────────────────────────────────

def build_payload(prompt, conversation_id=None, model_id=None, profile_arn=None, history=None):
    """Build the GenerateAssistantResponse request payload."""
    payload = {
        "conversationState": {
            "currentMessage": {
                "userInputMessage": {
                    "content": prompt,
                }
            },
            "chatTriggerType": "MANUAL",
        }
    }

    if model_id:
        payload["conversationState"]["currentMessage"]["userInputMessage"]["modelId"] = model_id

    if conversation_id:
        payload["conversationState"]["conversationId"] = conversation_id

    if history:
        payload["conversationState"]["history"] = history

    if profile_arn:
        payload["profileArn"] = profile_arn

    return payload


def send_request(url, payload, access_token):
    """Send the request and return the response object."""
    import requests

    headers = {
        "Content-Type": "application/x-amz-json-1.0",
        "x-amz-target": TARGET,
        "Authorization": f"Bearer {access_token}",
        "x-amzn-codewhisperer-optout": "false",
    }

    return requests.post(
        url,
        data=json.dumps(payload),
        headers=headers,
        stream=True,
        timeout=120,
    )


# ─── Event Stream Parser ─────────────────────────────────────────────────────

def parse_event_headers(header_bytes):
    """Parse AWS event stream headers to extract :event-type and :exception-type."""
    pos = 0
    headers = {}
    try:
        while pos < len(header_bytes):
            name_len = header_bytes[pos]
            pos += 1
            name = header_bytes[pos : pos + name_len].decode("utf-8")
            pos += name_len
            header_type = header_bytes[pos]
            pos += 1

            if header_type == 7:  # string
                value_len = struct.unpack("!H", header_bytes[pos : pos + 2])[0]
                pos += 2
                value = header_bytes[pos : pos + value_len].decode("utf-8")
                pos += value_len
                headers[name] = value
            elif header_type == 6:  # short
                pos += 2
            elif header_type == 4 or header_type == 5:  # bool
                pass
            elif header_type == 8:  # timestamp
                pos += 8
            elif header_type == 9:  # uuid
                pos += 16
            else:
                break
    except (IndexError, struct.error):
        pass
    return headers



def stream_response(response):
    """Parse and stream the event stream response. Returns full text."""
    buffer = b""
    text_parts = []

    for chunk in response.iter_content(chunk_size=None):
        if not chunk:
            continue
        buffer += chunk

        while len(buffer) >= 12:
            total_length = struct.unpack("!I", buffer[:4])[0]
            if total_length < 16 or len(buffer) < total_length:
                break

            headers_length = struct.unpack("!I", buffer[4:8])[0]
            payload_start = 12 + headers_length
            payload_end = total_length - 4

            evt_headers = parse_event_headers(buffer[12 : 12 + headers_length])
            event_type = evt_headers.get(":event-type")
            exception_type = evt_headers.get(":exception-type")
            payload = buffer[payload_start:payload_end]

            if exception_type and payload:
                try:
                    err = json.loads(payload)
                    print(f"\n[EXCEPTION: {exception_type}] {json.dumps(err, indent=2)}", file=sys.stderr)
                except Exception:
                    print(f"\n[EXCEPTION: {exception_type}] {payload[:200]}", file=sys.stderr)
            elif payload:
                try:
                    event = json.loads(payload)
                    handle_event(event, event_type, text_parts)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    pass

            buffer = buffer[total_length:]

    return "".join(text_parts)


def handle_event(event, event_type, text_parts):
    """Handle a decoded event."""
    if event_type == "AssistantResponseEvent":
        text = event.get("content", "")
        if text:
            print(text, end="", flush=True)
            text_parts.append(text)

    elif event_type == "MessageMetadataEvent":
        # Silently capture metadata
        pass

    elif event_type == "SupplementaryWebLinksEvent":
        links = event.get("supplementaryWebLinks", [])
        if links:
            print("\n\nReferences:", file=sys.stderr)
            for link in links:
                title = link.get("title", "")
                url = link.get("url", "")
                print(f"  - {title}: {url}", file=sys.stderr)

    elif event_type == "FollowupPromptEvent":
        prompts = event.get("followupPrompt", {})
        content = prompts.get("content", "")
        if content:
            print(f"\n[suggested followup] {content}", file=sys.stderr)

    elif event_type == "CodeReferenceEvent":
        refs = event.get("references", [])
        if refs:
            print("\n[code references]", file=sys.stderr)
            for ref in refs:
                print(f"  - {ref.get('licenseName', '')}: {ref.get('repository', '')}", file=sys.stderr)

    elif event_type == "ReasoningContentEvent":
        reasoning = event.get("content", {}).get("reasoningText", {}).get("text", "")
        if reasoning:
            print(f"[thinking] {reasoning[:100]}...", file=sys.stderr)

    elif event_type and event_type not in ("MetadataEvent", "MeteringEvent"):
        print(f"\n[{event_type}] {json.dumps(event)}", file=sys.stderr)


# ─── Interactive Mode ─────────────────────────────────────────────────────────

def interactive_mode(url, access_token, model_id=None, profile_arn=None):
    """Run an interactive chat session."""
    print("Q Developer Chat (type 'quit' or Ctrl+C to exit)")
    print("=" * 50)

    history = []
    conversation_id = None

    while True:
        try:
            prompt = input("\nYou: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nBye!")
            break

        if not prompt or prompt.lower() in ("quit", "exit", "q"):
            print("Bye!")
            break

        payload = build_payload(
            prompt,
            conversation_id=conversation_id,
            model_id=model_id,
            profile_arn=profile_arn,
            history=history if history else None,
        )

        print("\nAssistant: ", end="", flush=True)

        try:
            response = send_request(url, payload, access_token)

            if response.status_code != 200:
                try:
                    err = response.json()
                    print(f"\n[Error {response.status_code}] {json.dumps(err, indent=2)}")
                except Exception:
                    print(f"\n[Error {response.status_code}] {response.text[:500]}")
                continue

            assistant_text = stream_response(response)
            print()  # newline after streamed response

            # Add to history for multi-turn
            history.append({"userInputMessage": {"content": prompt}})
            history.append({"assistantResponseMessage": {"content": assistant_text}})

        except Exception as e:
            print(f"\n[Error] {e}")



# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Q Developer Chat - auto-authenticating test client",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Credential resolution order:
  1. --token flag
  2. --token-file flag
  3. Q_ACCESS_TOKEN environment variable
  4. Q Developer CLI's local database (~/.local/share/amazon-q/data.sqlite3)

Examples:
  %(prog)s "What is S3?"
  %(prog)s --interactive
  %(prog)s --token-file auth.json "Explain Lambda"
  Q_ACCESS_TOKEN=xxx %(prog)s "Hello"
        """,
    )
    parser.add_argument("prompt", nargs="?", default=None, help="The prompt to send")
    parser.add_argument("--interactive", "-i", action="store_true", help="Interactive chat mode")
    parser.add_argument("--region", default="us-east-1", choices=ENDPOINTS.keys(), help="AWS region")
    parser.add_argument("--token", default=None, help="Bearer access token")
    parser.add_argument("--token-file", default=None, help="Path to JSON file with access_token")
    parser.add_argument("--model", default=None, help="Model ID")
    parser.add_argument("--profile-arn", default=None, help="Q Developer profile ARN")

    args = parser.parse_args()

    if not args.prompt and not args.interactive:
        parser.print_help()
        print("\nError: provide a prompt or use --interactive mode")
        sys.exit(1)

    try:
        import requests  # noqa: F401
    except ImportError:
        print("ERROR: 'requests' library required. Install with: pip install requests")
        sys.exit(1)

    url = ENDPOINTS.get(args.region, ENDPOINTS["us-east-1"])

    # Resolve token
    access_token = resolve_token(args)
    print(f"  Token: ...{access_token[-8:]}", file=sys.stderr)
    print(f"  Endpoint: {url}", file=sys.stderr)
    print(file=sys.stderr)

    if args.interactive:
        interactive_mode(url, access_token, args.model, args.profile_arn)
        return

    # Single prompt mode
    payload = build_payload(args.prompt, model_id=args.model, profile_arn=args.profile_arn)

    response = send_request(url, payload, access_token)

    if response.status_code != 200:
        print(f"Error (HTTP {response.status_code}):")
        try:
            print(json.dumps(response.json(), indent=2))
        except Exception:
            print(response.text[:1000])
        sys.exit(1)

    stream_response(response)
    print()  # final newline


if __name__ == "__main__":
    main()
