#!/usr/bin/env python3
"""
Test script for Q Developer / CodeWhisperer GenerateAssistantResponse API
using Bearer Token authentication (Builder ID / Identity Center SSO).

Requirements:
  pip install requests

Usage:
  python scripts/test_send_message.py --token "your-access-token"
  python scripts/test_send_message.py --token-file path/to/auth.json
  python scripts/test_send_message.py --prompt "Explain S3" --token "..."
"""

import argparse
import json
import struct
import sys

ENDPOINTS = {
    "us-east-1": "https://q.us-east-1.amazonaws.com/",
    "eu-central-1": "https://q.eu-central-1.amazonaws.com/",
}

TARGET_HEADER = "AmazonCodeWhispererStreamingService.GenerateAssistantResponse"


def load_token(args):
    """Load the access token from args or file."""
    if args.token:
        return args.token

    if args.token_file:
        try:
            with open(args.token_file, "r") as f:
                data = json.load(f)
            token = data.get("access_token")
            if token:
                print(f"Loaded token from {args.token_file}")
                if data.get("start_url"):
                    print(f"  Start URL: {data['start_url']}")
                if data.get("region"):
                    print(f"  Region: {data['region']}")
                return token
            else:
                print(f"ERROR: No 'access_token' field in {args.token_file}")
                sys.exit(1)
        except FileNotFoundError:
            print(f"ERROR: File not found: {args.token_file}")
            sys.exit(1)
        except json.JSONDecodeError:
            print(f"ERROR: Invalid JSON in {args.token_file}")
            sys.exit(1)

    print("ERROR: No token provided. Use --token or --token-file")
    sys.exit(1)


def build_payload(prompt, conversation_id=None, model_id=None, profile_arn=None):
    """
    Build the GenerateAssistantResponse request payload.

    Matches the exact structure from the Smithy-generated serializer:
      - conversationState.currentMessage (required)
      - conversationState.chatTriggerType (required, must be "MANUAL")
      - conversationState.conversationId (optional)
      - profileArn (optional)
    """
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

    if profile_arn:
        payload["profileArn"] = profile_arn

    return payload


def build_headers(access_token):
    """
    Build request headers matching what the SDK sends:
      - Content-Type: application/x-amz-json-1.0
      - x-amz-target: AmazonCodeWhispererStreamingService.GenerateAssistantResponse
      - Authorization: Bearer <token>
      - x-amzn-codewhisperer-optout: true/false  (required by server)
    """
    return {
        "Content-Type": "application/x-amz-json-1.0",
        "x-amz-target": TARGET_HEADER,
        "Authorization": f"Bearer {access_token}",
        "x-amzn-codewhisperer-optout": "false",
    }


def parse_event_stream(response):
    """
    Parse AWS Event Stream binary frames from the response.

    Frame format:
      [total_length: 4 bytes, big-endian]
      [headers_length: 4 bytes, big-endian]
      [prelude_crc: 4 bytes]
      [headers: variable]
      [payload: variable]
      [message_crc: 4 bytes]
    """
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

            event_type = parse_event_headers(buffer[12 : 12 + headers_length])
            payload = buffer[payload_start:payload_end]

            if payload:
                try:
                    event = json.loads(payload)
                    handle_event(event, event_type, text_parts)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    try:
                        text = payload.decode("utf-8", errors="ignore")
                        if text.strip():
                            print(f"[raw] {text[:200]}", file=sys.stderr)
                    except Exception:
                        pass

            buffer = buffer[total_length:]

    return "".join(text_parts)


def parse_event_headers(header_bytes):
    """Parse AWS event stream headers to extract :event-type."""
    pos = 0
    event_type = None
    try:
        while pos < len(header_bytes):
            name_len = header_bytes[pos]
            pos += 1
            name = header_bytes[pos : pos + name_len].decode("utf-8")
            pos += name_len
            header_type = header_bytes[pos]
            pos += 1

            if header_type == 7:  # string type
                value_len = struct.unpack("!H", header_bytes[pos : pos + 2])[0]
                pos += 2
                value = header_bytes[pos : pos + value_len].decode("utf-8")
                pos += value_len
                if name == ":event-type":
                    event_type = value
            elif header_type == 6:  # short / 16-bit int
                pos += 2
            elif header_type == 4:  # boolean true
                pass
            elif header_type == 5:  # boolean false
                pass
            elif header_type == 8:  # timestamp
                pos += 8
            elif header_type == 9:  # uuid
                pos += 16
            else:
                break
    except (IndexError, struct.error):
        pass
    return event_type



def handle_event(event, event_type, text_parts):
    """Handle a decoded event stream event."""
    if event_type == "AssistantResponseEvent" or (
        event_type is None and "content" in event
    ):
        text = event.get("content", "")
        if text:
            print(text, end="", flush=True)
            text_parts.append(text)

    elif event_type == "ToolUseEvent":
        print(f"\n[tool-use] {json.dumps(event, indent=2)}", file=sys.stderr)

    elif event_type == "CodeReferenceEvent":
        print(f"\n[citation] {json.dumps(event, indent=2)}", file=sys.stderr)

    elif event_type == "MessageMetadataEvent":
        print(f"\n[metadata] {json.dumps(event, indent=2)}", file=sys.stderr)

    elif event_type == "SupplementaryWebLinksEvent":
        links = event.get("supplementaryWebLinks", [])
        for link in links:
            print(f"  [link] {link.get('title', '')}: {link.get('url', '')}", file=sys.stderr)

    elif event_type == "FollowupPromptEvent":
        print(f"\n[followup] {json.dumps(event, indent=2)}", file=sys.stderr)

    elif event_type == "ReasoningContentEvent":
        reasoning = event.get("content", {}).get("reasoningText", {}).get("text", "")
        if reasoning:
            print(f"[thinking] {reasoning[:100]}...", file=sys.stderr)

    elif event_type and "error" in event_type.lower():
        print(f"\n[ERROR] {json.dumps(event, indent=2)}", file=sys.stderr)

    elif event_type == "exception":
        print(f"\n[EXCEPTION] {json.dumps(event, indent=2)}", file=sys.stderr)

    else:
        label = event_type or "unknown"
        print(f"\n[{label}] {json.dumps(event, indent=2)}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(
        description="Test Q Developer GenerateAssistantResponse API with Bearer token"
    )
    parser.add_argument(
        "--prompt",
        default="What is Amazon S3? Reply in 2 sentences.",
        help="The prompt to send",
    )
    parser.add_argument(
        "--region",
        default="us-east-1",
        choices=ENDPOINTS.keys(),
        help="AWS region for the endpoint",
    )
    parser.add_argument("--token", default=None, help="Bearer access token")
    parser.add_argument(
        "--token-file", default=None, help="Path to JSON file with access_token"
    )
    parser.add_argument("--model", default=None, help="Model ID")
    parser.add_argument("--profile-arn", default=None, help="Q Developer profile ARN")
    parser.add_argument(
        "--conversation-id", default=None, help="Existing conversation ID"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Show request without sending"
    )
    args = parser.parse_args()

    url = ENDPOINTS.get(args.region, ENDPOINTS["us-east-1"])

    print(f"Endpoint:  {url}")
    print(f"Target:    {TARGET_HEADER}")
    print(f"Auth:      Bearer token")
    print(f"Prompt:    {args.prompt}")
    print("-" * 60)

    # Step 1: Load token
    access_token = load_token(args)
    print(f"Token:     ...{access_token[-8:]}")

    # Step 2: Build payload and headers
    payload = build_payload(
        args.prompt, args.conversation_id, args.model, args.profile_arn
    )
    payload_json = json.dumps(payload)
    headers = build_headers(access_token)

    if args.dry_run:
        print("\nHeaders:")
        for k, v in headers.items():
            if k == "Authorization":
                print(f"  {k}: Bearer ...{access_token[-8:]}")
            else:
                print(f"  {k}: {v}")
        print("\nPayload:")
        print(json.dumps(payload, indent=2))
        return

    print(f"\nPayload:")
    print(json.dumps(payload, indent=2))
    print("\n" + "=" * 60)
    print("Sending request...")
    print("=" * 60)

    # Step 3: Send the request
    try:
        import requests

        response = requests.post(
            url,
            data=payload_json,
            headers=headers,
            stream=True,
            timeout=120,
        )

        print(f"Status:       {response.status_code}")
        print(f"Content-Type: {response.headers.get('content-type', 'unknown')}")
        print(f"Request-ID:   {response.headers.get('x-amzn-requestid', 'unknown')}")
        print("-" * 60)

        if response.status_code != 200:
            print("Error response:")
            try:
                err = response.json()
                print(json.dumps(err, indent=2))
            except Exception:
                print(response.text[:1000])
            return

        # Step 4: Parse the event stream
        full_response = parse_event_stream(response)
        print("\n" + "=" * 60)
        print(f"Done. Response length: {len(full_response)} chars")

    except ImportError:
        print("ERROR: 'requests' library not installed. Run: pip install requests")
    except KeyboardInterrupt:
        print("\nInterrupted.")
    except Exception as e:
        print(f"Error: {e}")


if __name__ == "__main__":
    main()
