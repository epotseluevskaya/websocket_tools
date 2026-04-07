#!/usr/bin/env python3
"""
WebSocket Access Control Tester - Authenticated Mode (JWT)

Tests Socket.IO endpoints WITH JWT authentication.
Automatically reconnects if the server drops the connection due to bad credentials.

Authentication flow:
1. Connect to WebSocket
2. Receive: 0{"sid":"xxx",...}
3. Send: 40{"token":"eyJhbG..."}  ← Token in namespace connect
4. Receive: 40{"sid":"xxx"} or error

Usage:
    python ws_test_auth.py <requests_file> <websocket_url> --token <jwt_token>
    
Example:
    python ws_test_auth.py requests.txt wss://testapp.com/socket.io/?EIO=4&transport=websocket --token eyJhbG...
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
    MAGENTA = '\033[95m'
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


class AuthenticatedWebSocketTester:
    """Handles authenticated WebSocket testing with automatic reconnection."""
    
    def __init__(self, url: str, token: str, timeout: float = 10.0, max_retries: int = 3):
        self.url = url
        self.token = token
        self.timeout = timeout
        self.max_retries = max_retries
        self.ws = None
        self.authenticated = False
        self.session_id = None
        
    async def connect_and_authenticate(self) -> bool:
        """
        Establish connection and authenticate with JWT token.
        Returns True if authentication successful.
        """
        try:
            self.ws = await websockets.connect(
                self.url,
                close_timeout=5,
                open_timeout=self.timeout
            )
            
            # Step 1: Receive initial handshake (0{...})
            handshake = await asyncio.wait_for(self.ws.recv(), timeout=5.0)
            if handshake.startswith('0'):
                try:
                    handshake_data = json.loads(handshake[1:])
                    self.session_id = handshake_data.get('sid')
                except json.JSONDecodeError:
                    pass
            
            # Step 2: Send namespace connect WITH token
            auth_payload = json.dumps({"token": self.token})
            await self.ws.send(f"40{auth_payload}")
            
            # Step 3: Wait for auth response
            auth_response = await asyncio.wait_for(self.ws.recv(), timeout=5.0)
            
            # Check response
            if auth_response.startswith('40'):
                # Success! 40{"sid":"xxx"} means we're authenticated
                self.authenticated = True
                return True
            elif auth_response.startswith('44'):
                # Error response
                print(f"  {Colors.RED}Auth failed: {auth_response}{Colors.RESET}")
                self.authenticated = False
                return False
            else:
                # Unexpected response
                print(f"  {Colors.YELLOW}Unexpected auth response: {auth_response}{Colors.RESET}")
                self.authenticated = False
                return False
                
        except asyncio.TimeoutError:
            print(f"  {Colors.RED}Auth timeout{Colors.RESET}")
            return False
        except Exception as e:
            print(f"  {Colors.RED}Connection error: {e}{Colors.RESET}")
            return False
    
    def _is_closed(self) -> bool:
        """Check if websocket is closed (compatible with different websockets versions)."""
        if self.ws is None:
            return True
        # Try different API versions
        if hasattr(self.ws, 'closed'):
            return self.ws.closed
        if hasattr(self.ws, 'state'):
            from websockets.protocol import State
            return self.ws.state == State.CLOSED
        # Fallback: try to check if connection is open
        try:
            return not self.ws.open
        except AttributeError:
            return False
    
    async def ensure_connected(self) -> bool:
        """Ensure we have an authenticated connection, reconnecting if needed."""
        if self.ws is None or self._is_closed() or not self.authenticated:
            if self.ws and not self._is_closed():
                await self.ws.close()
            return await self.connect_and_authenticate()
        return True
    
    async def test_endpoint(self, request_line: str) -> dict:
        """
        Test a single endpoint with authentication.
        Automatically reconnects if connection is dropped.
        """
        endpoint, params = parse_request(request_line)
        if endpoint is None:
            return None
        
        result = {
            'endpoint': endpoint,
            'request': request_line,
            'authenticated': False,
            'response': None,
            'error': None,
            'status': None,  # 'success', 'denied', 'error'
            'reconnects': 0
        }
        
        for attempt in range(self.max_retries):
            try:
                if not await self.ensure_connected():
                    result['error'] = "Failed to authenticate"
                    result['status'] = 'auth_failed'
                    return result
                
                result['authenticated'] = True
                result['reconnects'] = attempt
                
                # Send the request
                await self.ws.send(request_line)
                
                # Wait for response
                response = await asyncio.wait_for(self.ws.recv(), timeout=self.timeout)
                result['response'] = response
                
                # Parse response type
                if response.startswith('42'):
                    # Success - got data back
                    result['status'] = 'success'
                elif response.startswith('44'):
                    # Error/denied
                    result['status'] = 'denied'
                    result['error'] = response
                elif response.startswith('41'):
                    # Disconnect
                    result['status'] = 'disconnected'
                    self.authenticated = False
                    continue  # Retry
                else:
                    result['status'] = 'unknown'
                
                return result
                
            except websockets.exceptions.ConnectionClosed as e:
                result['error'] = f"Connection closed: {e.code} {e.reason}"
                self.authenticated = False
                self.ws = None
                
                if attempt < self.max_retries - 1:
                    print(f"    {Colors.YELLOW}Connection dropped, reconnecting... (attempt {attempt + 2}){Colors.RESET}")
                    await asyncio.sleep(1)
                    continue
                else:
                    result['status'] = 'connection_lost'
                    return result
                    
            except asyncio.TimeoutError:
                result['error'] = "Response timeout"
                result['status'] = 'timeout'
                return result
                
            except Exception as e:
                result['error'] = f"{type(e).__name__}: {str(e)}"
                result['status'] = 'error'
                return result
        
        result['status'] = 'max_retries'
        return result
    
    async def close(self):
        """Close the WebSocket connection."""
        if self.ws and not self._is_closed():
            await self.ws.close()


async def run_tests(url: str, requests_file: str, token: str, delay: float = 0.5):
    """Run all tests from the requests file with authentication."""
    
    print(f"\n{Colors.BOLD}{'='*70}{Colors.RESET}")
    print(f"{Colors.BOLD}WebSocket Access Control Test - AUTHENTICATED MODE (JWT){Colors.RESET}")
    print(f"{Colors.BOLD}{'='*70}{Colors.RESET}")
    print(f"\n{Colors.CYAN}Target:{Colors.RESET} {url}")
    print(f"{Colors.CYAN}Requests file:{Colors.RESET} {requests_file}")
    print(f"{Colors.CYAN}Token:{Colors.RESET} {token[:20]}...{token[-10:] if len(token) > 30 else ''}")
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
    
    # Initialize tester
    tester = AuthenticatedWebSocketTester(url, token)
    
    # Initial connection
    print(f"{Colors.MAGENTA}Establishing authenticated connection...{Colors.RESET}")
    if await tester.connect_and_authenticate():
        print(f"{Colors.GREEN}✓ Authentication successful!{Colors.RESET}")
        if tester.session_id:
            print(f"  Session ID: {tester.session_id}")
    else:
        print(f"{Colors.RED}✗ Authentication failed!{Colors.RESET}")
        print(f"  Check your JWT token and try again.")
        return
    
    print()
    
    results = {
        'success': [],      # Endpoint returned data
        'denied': [],       # Access denied (44 error)
        'timeout': [],      # No response
        'errors': []        # Other errors
    }
    
    for i, request_line in enumerate(lines, 1):
        endpoint, _ = parse_request(request_line)
        if endpoint is None:
            continue
            
        print(f"[{i}/{len(lines)}] Testing: {Colors.BLUE}{endpoint}{Colors.RESET}")
        
        result = await tester.test_endpoint(request_line)
        
        if result['status'] == 'success':
            print(f"  {Colors.GREEN}► SUCCESS - Got response{Colors.RESET}")
            if result['response']:
                resp_preview = result['response'][:100]
                print(f"  Response: {resp_preview}...")
            if result['reconnects'] > 0:
                print(f"  {Colors.YELLOW}(reconnected {result['reconnects']} time(s)){Colors.RESET}")
            results['success'].append(result)
            
        elif result['status'] == 'denied':
            print(f"  {Colors.YELLOW}► DENIED - Access forbidden{Colors.RESET}")
            results['denied'].append(result)
            
        elif result['status'] == 'timeout':
            print(f"  {Colors.YELLOW}► TIMEOUT - No response{Colors.RESET}")
            results['timeout'].append(result)
            
        elif result['status'] == 'auth_failed':
            print(f"  {Colors.RED}► AUTH FAILED - Could not authenticate{Colors.RESET}")
            results['errors'].append(result)
            
        else:
            print(f"  {Colors.RED}► ERROR: {result['error']}{Colors.RESET}")
            results['errors'].append(result)
        
        # Small delay between requests
        await asyncio.sleep(delay)
    
    # Cleanup
    await tester.close()
    
    # Summary
    print(f"\n{Colors.BOLD}{'='*70}{Colors.RESET}")
    print(f"{Colors.BOLD}SUMMARY{Colors.RESET}")
    print(f"{Colors.BOLD}{'='*70}{Colors.RESET}")
    
    print(f"\n{Colors.GREEN}Successful (data returned): {len(results['success'])}{Colors.RESET}")
    for r in results['success']:
        print(f"  • {r['endpoint']}")
    
    print(f"\n{Colors.YELLOW}Denied (access forbidden): {len(results['denied'])}{Colors.RESET}")
    for r in results['denied']:
        print(f"  • {r['endpoint']}")
    
    print(f"\n{Colors.YELLOW}Timeout (no response): {len(results['timeout'])}{Colors.RESET}")
    for r in results['timeout']:
        print(f"  • {r['endpoint']}")
    
    print(f"\n{Colors.RED}Errors: {len(results['errors'])}{Colors.RESET}")
    for r in results['errors']:
        print(f"  • {r['endpoint']}: {r['error']}")
    
    # Save detailed results
    output_file = f"auth_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(output_file, 'w') as f:
        json.dump(results, f, indent=2, default=str)
    print(f"\n{Colors.CYAN}Detailed results saved to: {output_file}{Colors.RESET}")


def main():
    parser = argparse.ArgumentParser(
        description='Test WebSocket endpoints for access control WITH JWT authentication',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
Example:
    python ws_test_auth.py requests.txt wss://testapp.com/socket.io/?EIO=4&transport=websocket --token eyJhbG...
    
Authentication flow:
    1. Connect to WebSocket
    2. Receive: 0{"sid":"xxx",...}
    3. Send: 40{"token":"<your_token>"}
    4. Receive: 40{"sid":"xxx"} (success) or 44{...} (error)

Request file format (one per line):
    42["/view/list",{"includeSystem":true,"pageIndex":0}]
    42["/user/profile",{"userId":"123"}]
        '''
    )
    parser.add_argument('requests_file', help='File containing requests to test (one per line)')
    parser.add_argument('url', help='WebSocket URL to connect to')
    parser.add_argument('--token', '-t', required=True,
                        help='JWT token for authentication')
    parser.add_argument('--delay', type=float, default=0.5, 
                        help='Delay between requests in seconds (default: 0.5)')
    parser.add_argument('--timeout', type=float, default=10.0,
                        help='Response timeout in seconds (default: 10)')
    parser.add_argument('--retries', type=int, default=3,
                        help='Max reconnection attempts per request (default: 3)')
    
    args = parser.parse_args()
    
    asyncio.run(run_tests(args.url, args.requests_file, args.token, args.delay))


if __name__ == '__main__':
    main()
