import asyncio
import websockets
import json
import signal
from datasketch import MinHash, MinHashLSH
import time
from collections import Counter
from duckdb_writer import DuplicateClusterWriter
from datetime import datetime
import logging
import redis

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(message)s',
    handlers=[
        logging.FileHandler('stats.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

uri = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"

WINDOW_HOURS = 6  
redis_client = redis.Redis(host='localhost', port=6379, decode_responses=False)
db_writer = DuplicateClusterWriter(
    db_path="spam_detection.db",
    batch_size=100,
    flush_interval=10.0
)

lsh = MinHashLSH(
    threshold=0.8, 
    num_perm=256,
    storage_config={
        'type': 'redis',
        'redis': {'host': 'localhost', 'port': 6379}
    }
)

text_store = {}
seen_posts = set()
stats = Counter()
start_time = time.time()
last_stats_time = time.time()

shutdown_event = asyncio.Event()

async def connect_with_retry(max_retries=5, base_delay=1, max_delay=30, connect_timeout=10):
    last_exception = None
    
    for attempt in range(max_retries):
        try:
            print(f"Connection attempt {attempt + 1}/{max_retries}")
            async with asyncio.timeout(connect_timeout):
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
    global last_stats_time
    while True and not shutdown_event.is_set():
        websocket = None
        try:
            websocket = await connect_with_retry()
            
            while True and not shutdown_event.is_set():
                try:
                    message = await asyncio.wait_for(websocket.recv(), timeout=5)
                    if shutdown_event.is_set():
                        break
                        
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

                    if 'Feed: "' in payload:
                        continue
                        
                    post_id = f"{data.get('did')}:{commit.get('rkey')}"
                    
                    if post_id in seen_posts:
                        continue
                    
                    seen_posts.add(post_id)
                    
                    m = MinHash(num_perm=256)
                    for word in payload.split():
                        m.update(word.encode('utf8'))
                    
                    duplicates = lsh.query(m)
                    if duplicates:
                        stats['duplicates_found'] += 1
                        print(f"DUPLICATE FOUND: {post_id} - {payload} matches:")
                        for dup_id in duplicates:
                            dup_text_key = f"text:{dup_id}"
                            dup_text = redis_client.get(dup_text_key)
                            dup_text = dup_text.decode('utf-8') if dup_text else 'Text expired/not found'
                            print(f" - {dup_id}: {dup_text}")
                        
                        created_at = datetime.fromisoformat(record.get('createdAt').replace('Z', '+00:00'))
                        db_writer.add_duplicate_cluster(
                            post_id=post_id,
                            user_did=data.get('did'),
                            post_text=payload,
                            created_at=created_at,
                            duplicate_ids=duplicates
                        )
                    
                    lsh.insert(post_id, m)
                    
                    text_key = f"text:{post_id}"
                    redis_client.setex(text_key, WINDOW_HOURS * 3600, payload)
                    
                    stats['total_posts'] += 1
                    
                    current_time = time.time()
                    if stats['total_posts'] % 1000 == 0 or (current_time - last_stats_time) >= 30:
                        elapsed = current_time - start_time
                        rate = stats['total_posts'] / elapsed if elapsed > 0 else 0
                        dup_rate = (stats['duplicates_found'] / stats['total_posts'] * 100) if stats['total_posts'] > 0 else 0
                        redis_keys = redis_client.dbsize()
                        if await db_writer.should_flush():
                            flushed = db_writer.flush()
                            logger.info(f"[DUCKDB] Flushed {flushed} events to database")
                        logger.info(f"[STATS] Posts: {stats['total_posts']} | Rate: {rate:.1f}/sec | Dups: {stats['duplicates_found']} ({dup_rate:.2f}%) | Redis keys: {redis_keys}")
                        last_stats_time = current_time
                    
                except asyncio.TimeoutError:
                    continue
                except websockets.ConnectionClosed:
                    print("Connection closed by server")
                    break
                    
        except Exception as e:
            print(f"Fatal error: {e}")
            if not shutdown_event.is_set():
                await asyncio.sleep(5)
        finally:
            if websocket:
                try:
                    await asyncio.wait_for(websocket.close(), timeout=2)
                    print("WebSocket closed cleanly")
                except asyncio.TimeoutError:
                    print("WebSocket close timed out, forcing shutdown")
                except:
                    pass
            
            if shutdown_event.is_set():
                print("Shutdown requested, exiting reconnect loop")
                break

def signal_handler():
    print("\nShutting down gracefully...")
    shutdown_event.set()

async def main():
    loop = asyncio.get_running_loop()
    
    def handle_shutdown(signum, frame):
        print("\nShutdown signal received...")
        shutdown_event.set()
    
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)
    
    try:
        await listen_to_websocket()
    except asyncio.CancelledError:
        print("Task cancelled")
    finally:
        db_writer.flush()
        db_writer.close()
        
        elapsed = time.time() - start_time
        logger.info(f"[FINAL STATS] Total runtime: {elapsed:.1f}s | Posts: {stats['total_posts']} | Duplicates: {stats['duplicates_found']} | Avg rate: {stats['total_posts']/elapsed:.1f}/sec")
        print("Shutdown complete")

if __name__ == "__main__":
    asyncio.run(main())
