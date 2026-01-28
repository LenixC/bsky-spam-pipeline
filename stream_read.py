import asyncio
import websockets
import json
from datasketch import MinHash, MinHashLSH
import time

uri = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"
lsh = MinHashLSH(threshold=0.5, num_perm=256)
text_store = {}

async def connect_with_retry(max_retries=5, base_delay=1, max_delay=30, connect_timeout=10):
    """Connect with exponential backoff retry logic."""
    last_exception = None
    
    for attempt in range(max_retries):
        try:
            print(f"Connection attempt {attempt + 1}/{max_retries}")
            async with asyncio.timeout(connect_timeout):  # Python 3.11+
                websocket = await websockets.connect(uri)
            print("Connected successfully")
            return websocket
        except asyncio.TimeoutError:
            print(f"Connection timeout after {connect_timeout}s")
        except Exception as e:
            last_exception = e
            print(f"Connection failed: {e}")
        
        if attempt < max_retries - 1:
            delay = min(base_delay * (2 ** attempt), max_delay)
            print(f"Retrying in {delay}s...")
            await asyncio.sleep(delay)
    
    raise Exception(f"Failed to connect after {max_retries} attempts: {last_exception}")

async def listen_to_websocket():
    while True:
        try:
            websocket = await connect_with_retry()
            
            while True:
                try:
                    message = await asyncio.wait_for(websocket.recv(), timeout=30)
                    data = json.loads(message)
                    
                    commit = data.get('commit', {})
                    if not commit:
                        continue
                        
                    record = commit.get('record', {})
                    collection = record.get('$type')
                    
                    if collection != 'app.bsky.feed.post':
                        continue
                        
                    if record.get('feeds') or record.get('service'):
                        continue
                        
                    payload = record.get('text')
                    if not payload:
                        continue
                        
                    post_id = f"{data.get('did')}:{commit.get('rkey')}"
                    
                    m = MinHash(num_perm=256)
                    for word in payload.split():
                        m.update(word.encode('utf8'))
                    
                    duplicates = lsh.query(m)
                    if duplicates:
                        print(f"DUPLICATE FOUND: {post_id} - {payload} matches:")
                        for dup_id in duplicates:
                            print(f" - {dup_id}: {text_store.get(dup_id, 'Text not found')}")
                    
                    lsh.insert(post_id, m)
                    text_store[post_id] = payload
                    
                except asyncio.TimeoutError:
                    print("Receive timeout - keeping connection alive")
                    continue
                except websockets.ConnectionClosed:
                    print("Connection closed by server")
                    break
                    
        except Exception as e:
            print(f"Fatal error: {e}")
            await asyncio.sleep(5)

asyncio.run(listen_to_websocket())  
