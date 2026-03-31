"""
Derive Polymarket CLOB API credentials from a MetaMask private key.

Uses py-clob-client to derive the API key, secret and passphrase that
Polymarket's CLOB requires for authenticated endpoints.

SECURITY RULES:
- Private key is read via getpass (no terminal echo).
- It is NEVER logged, printed, or written to disk.
- It exists only in local memory for the duration of this script.

Usage:
    python scripts/setup_polymarket_key.py

Output:
    Ready-to-paste .env lines — copy them and run the agent.
"""
from __future__ import annotations

import sys
from getpass import getpass

CLOB_HOST = "https://clob.polymarket.com"
POLYGON_CHAIN_ID = 137
WALLET_ADDRESS = "0x1f94122335DD30e42883C8853fF71ad50384E79d"


def _check_deps() -> None:
    try:
        from py_clob_client.client import ClobClient  # noqa: F401
    except ImportError:
        print("ERROR: py-clob-client not installed.")
        print("Run: pip install py-clob-client")
        sys.exit(1)


def _validate_key_format(key: str) -> str:
    """Strip 0x prefix if present and validate hex length."""
    raw = key.strip()
    if raw.startswith("0x") or raw.startswith("0X"):
        raw = raw[2:]
    if len(raw) != 64:
        print(f"ERROR: Expected 64 hex characters, got {len(raw)}.")
        print("Make sure you export the raw private key from MetaMask.")
        sys.exit(1)
    try:
        int(raw, 16)
    except ValueError:
        print("ERROR: Private key contains non-hex characters.")
        sys.exit(1)
    return "0x" + raw.lower()


def main() -> None:
    _check_deps()
    from py_clob_client.client import ClobClient

    print()
    print("=" * 60)
    print("  Polymarket CLOB Credential Setup")
    print("=" * 60)
    print()
    print("This script derives your CLOB API credentials from your")
    print("MetaMask private key using Polymarket's key derivation.")
    print()
    print("How to export your private key from MetaMask:")
    print("  1. Open MetaMask → Account Details → Export Private Key")
    print("  2. Enter your MetaMask password")
    print("  3. Copy the 64-char hex string (with or without 0x prefix)")
    print()
    print(f"Wallet expected: {WALLET_ADDRESS}")
    print("Network: Polygon (chain 137)")
    print()
    print("The key will NOT be displayed, logged, or saved anywhere.")
    print()

    private_key = getpass("Paste your MetaMask private key (hidden): ")
    if not private_key.strip():
        print("ERROR: No key provided.")
        sys.exit(1)

    private_key = _validate_key_format(private_key)

    print()
    print("Connecting to Polymarket CLOB and deriving credentials...")

    try:
        client = ClobClient(
            host=CLOB_HOST,
            chain_id=POLYGON_CHAIN_ID,
            key=private_key,
        )
        creds = client.create_or_derive_api_creds()
    except Exception as exc:
        print(f"ERROR: Could not derive credentials: {exc}")
        print()
        print("Common causes:")
        print("  - Wrong private key (wrong wallet address)")
        print("  - Network issue reaching clob.polymarket.com")
        print("  - Wallet not registered on Polymarket (sign in at polymarket.com first)")
        sys.exit(1)
    finally:
        # Overwrite private key variable — not foolproof but best-effort
        private_key = "0" * 66

    # Derive proxy/funder address (same as wallet for direct accounts)
    proxy_address = WALLET_ADDRESS

    print()
    print("=" * 60)
    print("  SUCCESS — copy these lines to your .env file")
    print("=" * 60)
    print()
    print(f"POLYMARKET_API_KEY={creds.api_key}")
    print(f"POLYMARKET_API_SECRET={creds.api_secret}")
    print(f"POLYMARKET_API_PASSPHRASE={creds.api_passphrase}")
    print(f"POLYMARKET_PROXY_ADDRESS={proxy_address}")
    print()
    print("After updating .env, you also need active market IDs.")
    print("Get them from: https://polymarket.com (active markets)")
    print("Example format for .env:")
    print("  POLYMARKET_MARKET_IDS=0xabc123...,0xdef456...")
    print()


if __name__ == "__main__":
    main()
