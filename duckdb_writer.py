import duckdb
import uuid
from datetime import datetime
from typing import List, Dict, Optional
import asyncio
from collections import defaultdict


class DuplicateClusterWriter:
    def __init__(self, db_path: str = "spam_detection.db", batch_size: int = 100, flush_interval: float = 10.0):
        """
        Initialize DuckDB writer with micro-batching
        
        Args:
            db_path: Path to DuckDB database file (or MotherDuck connection string)
            batch_size: Number of records to buffer before flushing
            flush_interval: Seconds between automatic flushes
        """
        self.db_path = db_path
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        
        self.conn = duckdb.connect(db_path)
        self._init_schema()
        
        self.event_buffer: List[Dict] = []
        self.cluster_map: Dict[str, uuid.UUID] = {}  
        self.cluster_stats: Dict[uuid.UUID, Dict] = defaultdict(lambda: {
            'post_ids': set(),
            'user_dids': set(),
            'first_seen': None,
            'last_seen': None,
            'sample_text': None
        })
        
        self.last_flush_time = asyncio.get_event_loop().time()
    
    def _init_schema(self):
        """Create tables if they don't exist"""
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS duplicate_events (
                event_id VARCHAR PRIMARY KEY,
                cluster_id VARCHAR,
                post_id VARCHAR,
                user_did VARCHAR,
                post_text VARCHAR,
                created_at TIMESTAMP,
                detected_at TIMESTAMP
            )
        """)
        
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS cluster_stats (
                cluster_id VARCHAR PRIMARY KEY,
                first_seen TIMESTAMP,
                last_seen TIMESTAMP,
                post_count INTEGER,
                unique_users INTEGER,
                sample_text VARCHAR
            )
        """)
    
    def add_duplicate_cluster(self, post_id: str, user_did: str, post_text: str, 
                            created_at: datetime, duplicate_ids: List[str]):
        """
        Add a detected duplicate to the buffer
        
        Args:
            post_id: ID of the post that matched
            user_did: User who made the post
            post_text: Text content of the post
            created_at: When the post was created
            duplicate_ids: List of post_ids this matches (from LSH query)
        """
        detected_at = datetime.now()
        
        cluster_id = None
        for dup_id in duplicate_ids:
            if dup_id in self.cluster_map:
                cluster_id = self.cluster_map[dup_id]
                break
        
        if cluster_id is None:
            cluster_id = uuid.uuid4()
        
        self.cluster_map[post_id] = cluster_id
        for dup_id in duplicate_ids:
            self.cluster_map[dup_id] = cluster_id
        
        event = {
            'event_id': str(uuid.uuid4()),
            'cluster_id': str(cluster_id),
            'post_id': post_id,
            'user_did': user_did,
            'post_text': post_text,
            'created_at': created_at,
            'detected_at': detected_at
        }
        self.event_buffer.append(event)
        
        stats = self.cluster_stats[cluster_id]
        stats['post_ids'].add(post_id)
        stats['user_dids'].add(user_did)
        if stats['first_seen'] is None or detected_at < stats['first_seen']:
            stats['first_seen'] = detected_at
        if stats['last_seen'] is None or detected_at > stats['last_seen']:
            stats['last_seen'] = detected_at
        if stats['sample_text'] is None:
            stats['sample_text'] = post_text
    
    async def should_flush(self) -> bool:
        """Check if buffer should be flushed"""
        current_time = asyncio.get_event_loop().time()
        time_since_flush = current_time - self.last_flush_time
        
        return (len(self.event_buffer) >= self.batch_size or 
                time_since_flush >= self.flush_interval)
    
    def flush(self):
        """Write buffered data to DuckDB"""
        if not self.event_buffer:
            return
        
        self.conn.executemany("""
            INSERT INTO duplicate_events 
            (event_id, cluster_id, post_id, user_did, post_text, created_at, detected_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, [(e['event_id'], e['cluster_id'], e['post_id'], e['user_did'], 
               e['post_text'], e['created_at'], e['detected_at']) 
              for e in self.event_buffer])
        
        for cluster_id, stats in self.cluster_stats.items():
            self.conn.execute("""
                INSERT INTO cluster_stats 
                (cluster_id, first_seen, last_seen, post_count, unique_users, sample_text)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (cluster_id) DO UPDATE SET
                    last_seen = EXCLUDED.last_seen,
                    post_count = EXCLUDED.post_count,
                    unique_users = EXCLUDED.unique_users
            """, (str(cluster_id), stats['first_seen'], stats['last_seen'], 
                  len(stats['post_ids']), len(stats['user_dids']), stats['sample_text']))
        
        flushed_count = len(self.event_buffer)
        self.event_buffer.clear()
        self.cluster_stats.clear()
        self.last_flush_time = asyncio.get_event_loop().time()
        
        return flushed_count
    
    def close(self):
        """Flush remaining data and close connection"""
        self.flush()
        self.conn.close()
    
    def get_top_clusters(self, limit: int = 10) -> List[Dict]:
        """Query top clusters by post count"""
        result = self.conn.execute("""
            SELECT cluster_id, first_seen, last_seen, post_count, unique_users, sample_text
            FROM cluster_stats
            ORDER BY post_count DESC
            LIMIT ?
        """, [limit]).fetchall()
        
        return [{'cluster_id': r[0], 'first_seen': r[1], 'last_seen': r[2],
                 'post_count': r[3], 'unique_users': r[4], 'sample_text': r[5]}
                for r in result]
    
    def get_cluster_posts(self, cluster_id: str, limit: int = 100) -> List[Dict]:
        """Get all posts in a cluster"""
        result = self.conn.execute("""
            SELECT post_id, user_did, post_text, created_at, detected_at
            FROM duplicate_events
            WHERE cluster_id = ?
            ORDER BY detected_at
            LIMIT ?
        """, [cluster_id, limit]).fetchall()
        
        return [{'post_id': r[0], 'user_did': r[1], 'post_text': r[2],
                 'created_at': r[3], 'detected_at': r[4]}
                for r in result]
