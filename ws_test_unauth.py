#!/usr/bin/env python3
"""
WebSocket Access Control Tester - Unauthenticated Mode

Tests Socket.IO endpoints without authentication to check for access control issues.
Reads request payloads from a file (one per line) and reports which endpoints
are accessible without credentials.

Usage:
    python ws_test_unauth.py <requests_file> <websocket_url>
    
Example:
    python ws_test_unauth.py requests.txt wss://testapp.com/socket.io/?EIO=4&transport=websocket
"""

import asyncio
import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

try:
    import websockets
except ImportError:
    print("Error: websockets library required. Install with: pip install websockets")
    sys.exit(1)


class Colors:
    """ANSI color codes for terminal output."""
    GREEN = '\033[92m'
    RED = '\033[91m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    RESET = '\033[0m'
    BOLD = '\033[1m'


def parse_request(line: str) -> tuple[str, dict | None]:
    """
    Parse a Socket.IO request line.
    Format: 42["/endpoint",{...}]
    Returns: (endpoint, params) or (raw_line, None) if parsing fails
    """
    line = line.strip()
    if not line:
        return None, None
    
    # Socket.IO message format: <packet_type><data>
    # 42 = EVENT packet
    if line.startswith('42'):
        try:
            json_part = line[2:]  # Remove '42' prefix
            data = json.loads(json_part)
            if isinstance(data, list) and len(data) >= 1:
                endpoint = data[0]
                params = data[1] if len(data) > 1 else {}
                return endpoint, params
        except json.JSONDecodeError:
            pass
    
    return line, None


async def test_endpoint_unauth(url: str, request_line: str, timeout: float = 10.0) -> dict:
    """
    Test a single endpoint without authentication.
    
    Returns a dict with test results:
    - endpoint: the endpoint being tested
    - request: the full request line
    - connected: whether connection was established
    - response: any response received
    - error: any error encountered
    - accessible: whether endpoint appears accessible without auth
    """
    endpoint, params = parse_request(request_line)
    if endpoint is None:
        return None
    
    result = {
        'endpoint': endpoint,
        'request': request_line,
        'connected': False,
        'handshake_response': None,
        'namespace_response': None,
        'endpoint_response': None,
        'error': None,
        'accessible': False
    }
    
    try:
        async with websockets.connect(
            url,
            close_timeout=5,
            open_timeout=timeout
        ) as ws:
            result['connected'] = True
            
            # Step 1: Receive initial handshake (0{...})
            try:
                handshake = await asyncio.wait_for(ws.recv(), timeout=5.0)
                result['handshake_response'] = handshake
            except asyncio.TimeoutError:
                result['error'] = "Timeout waiting for handshake"
                return result
            
            # Step 2: Send namespace connect without auth (just "40")
            await ws.send("40")
            
            # Step 3: Wait for namespace response
            try:
                ns_response = await asyncio.wait_for(ws.recv(), timeout=5.0)
                result['namespace_response'] = ns_response
                
                # Check if we got an error response (44 = ERROR)
                if ns_response.startswith('44'):
                    result['error'] = f"Auth required: {ns_response}"
                    return result
                    
            except asyncio.TimeoutError:
                result['error'] = "Timeout waiting for namespace response"
                return result
            
            # Step 4: If we got here without auth error, try the actual request
            await ws.send(request_line)
            
            # Step 5: Wait for response
            try:
                response = await asyncio.wait_for(ws.recv(), timeout=5.0)
                result['endpoint_response'] = response
                
                # Check response type
                if response.startswith('42'):
                    # Got a valid response - endpoint is accessible!
                    result['accessible'] = True
                elif response.startswith('44'):
                    result['error'] = f"Error response: {response}"
                else:
                    # Some other response, might still be accessible
                    result['accessible'] = True
                    
            except asyncio.TimeoutError:
                result['error'] = "Timeout waiting for endpoint response"
                
    except websockets.exceptions.ConnectionClosed as e:
        result['error'] = f"Connection closed: {e.code} {e.reason}"
    except Exception as e:
        result['error'] = f"Connection error: {type(e).__name__}: {str(e)}"
    
    return result


async def run_tests(url: str, requests_file: str, delay: float = 0.5):
    """Run all tests from the requests file."""
    
    print(f"\n{Colors.BOLD}{'='*70}{Colors.RESET}")
    print(f"{Colors.BOLD}WebSocket Access Control Test - UNAUTHENTICATED MODE{Colors.RESET}")
    print(f"{Colors.BOLD}{'='*70}{Colors.RESET}")
    print(f"\n{Colors.CYAN}Target:{Colors.RESET} {url}")
    print(f"{Colors.CYAN}Requests file:{Colors.RESET} {requests_file}")
    print(f"{Colors.CYAN}Started:{Colors.RESET} {datetime.now().isoformat()}")
    print(f"\n{Colors.BOLD}{'-'*70}{Colors.RESET}\n")
    
    # Read requests
    requests_path = Path(requests_file)
    if not requests_path.exists():
        print(f"{Colors.RED}Error: File not found: {requests_file}{Colors.RESET}")
        return
    
    with open(requests_path, 'r') as f:
        lines = [line.strip() for line in f if line.strip()]
    
    print(f"Loaded {len(lines)} requests to test\n")
    
    results = {
        'accessible': [],
        'blocked': [],
        'errors': []
    }
    
    for i, request_line in enumerate(lines, 1):
        endpoint, _ = parse_request(request_line)
        if endpoint is None:
            continue
            
        print(f"[{i}/{len(lines)}] Testing: {Colors.BLUE}{endpoint}{Colors.RESET}")
        
        result = await test_endpoint_unauth(url, request_line)
        
        if result['accessible']:
            print(f"  {Colors.GREEN}► ACCESSIBLE without auth!{Colors.RESET}")
            if result['endpoint_response']:
                resp_preview = result['endpoint_response'][:100]
                print(f"  Response: {resp_preview}...")
            results['accessible'].append(result)
        elif result['error']:
            if 'Auth required' in str(result['error']) or 'Connection closed' in str(result['error']):
                print(f"  {Colors.YELLOW}► Blocked (auth required){Colors.RESET}")
                results['blocked'].append(result)
            else:
                print(f"  {Colors.RED}► Error: {result['error']}{Colors.RESET}")
                results['errors'].append(result)
        else:
            print(f"  {Colors.YELLOW}► Blocked{Colors.RESET}")
            results['blocked'].append(result)
        
        # Small delay between requests
        await asyncio.sleep(delay)
    
    # Summary
    print(f"\n{Colors.BOLD}{'='*70}{Colors.RESET}")
    print(f"{Colors.BOLD}SUMMARY{Colors.RESET}")
    print(f"{Colors.BOLD}{'='*70}{Colors.RESET}")
    
    print(f"\n{Colors.GREEN}Accessible without auth: {len(results['accessible'])}{Colors.RESET}")
    for r in results['accessible']:
        print(f"  • {r['endpoint']}")
    
    print(f"\n{Colors.YELLOW}Blocked (auth required): {len(results['blocked'])}{Colors.RESET}")
    
    print(f"\n{Colors.RED}Errors: {len(results['errors'])}{Colors.RESET}")
    for r in results['errors']:
        print(f"  • {r['endpoint']}: {r['error']}")
    
    # Save detailed results
    output_file = f"unauth_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(output_file, 'w') as f:
        json.dump(results, f, indent=2, default=str)
    print(f"\n{Colors.CYAN}Detailed results saved to: {output_file}{Colors.RESET}")


def main():
    parser = argparse.ArgumentParser(
        description='Test WebSocket endpoints for access control without authentication',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
Example:
    python ws_test_unauth.py requests.txt wss://testapp.com/socket.io/?EIO=4&transport=websocket
    
Request file format (one per line):
    42["/view/list",{"includeSystem":true,"pageIndex":0}]
    42["/user/profile",{"userId":"123"}]
        '''
    )
    parser.add_argument('requests_file', help='File containing requests to test (one per line)')
    parser.add_argument('url', help='WebSocket URL to connect to')
    parser.add_argument('--delay', type=float, default=0.5, 
                        help='Delay between requests in seconds (default: 0.5)')
    parser.add_argument('--timeout', type=float, default=10.0,
                        help='Connection timeout in seconds (default: 10)')
    
    args = parser.parse_args()
    
    asyncio.run(run_tests(args.url, args.requests_file, args.delay))


if __name__ == '__main__':
    main()
