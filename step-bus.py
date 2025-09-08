#!/usr/bin/env python3
"""
STEP-BUS: Universal Event Bus Architecture
Receives STEP messages and routes to subscribers
"""

import json
import time
import uuid
import asyncio
import logging
from typing import Dict, List, Set, Callable, Optional
from dataclasses import dataclass, asdict
from collections import defaultdict
import threading
from queue import Queue
import websockets
from fastapi import FastAPI, WebSocket
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from contextlib import asynccontextmanager
try:
    import redis
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False
    redis = None

# STEP Message Model
class StepMessage(BaseModel):
    id: str = ""
    space: Optional[Dict] = None
    time: Optional[Dict] = None  
    event: Optional[Dict] = None
    psychology: Optional[Dict] = None

@dataclass
class Subscription:
    id: str
    subscriber_id: str
    pattern: Dict
    callback: Optional[Callable] = None
    websocket: Optional[WebSocket] = None
    active: bool = True

class StepBus:
    def __init__(self, redis_url: str = "redis://localhost:6379"):
        self.subscribers: Dict[str, List[Subscription]] = defaultdict(list)
        self.message_queue = Queue()
        self.running = False
        
        # Optional Redis connection
        self.redis_client = None
        if REDIS_AVAILABLE and redis_url:
            try:
                self.redis_client = redis.from_url(redis_url)
            except Exception as e:
                logging.warning(f"Redis connection failed: {e}")
        
        self.message_history: List[StepMessage] = []
        self.stats = {
            "messages_received": 0,
            "messages_routed": 0,
            "active_subscriptions": 0
        }
        
    def start(self):
        """Start the STEP-BUS processing"""
        self.running = True
        
        # Start message processor thread
        processor_thread = threading.Thread(target=self._process_messages, daemon=True)
        processor_thread.start()
        
        logging.info("STEP-BUS started")
    
    def stop(self):
        """Stop the STEP-BUS"""
        self.running = False
        logging.info("STEP-BUS stopped")
    
    def publish(self, step: StepMessage) -> str:
        """Publish a STEP message to the bus"""
        if not step.id:
            step.id = str(uuid.uuid4())
        
        # Add to queue for processing
        self.message_queue.put(step)
        self.stats["messages_received"] += 1
        
        # Store in Redis for persistence
        if self.redis_client:
            try:
                self.redis_client.lpush("step:history", step.json())
                self.redis_client.ltrim("step:history", 0, 10000)  # Keep last 10k messages
            except Exception as e:
                logging.warning(f"Redis storage failed: {e}")
        
        # Keep in-memory history (last 1000 messages)
        self.message_history.append(step)
        if len(self.message_history) > 1000:
            self.message_history.pop(0)
        
        logging.debug(f"Published STEP: {step.id}")
        return step.id
    
    def subscribe(self, pattern: Dict, callback: Callable = None, websocket: WebSocket = None, subscriber_id: str = None) -> str:
        """Subscribe to STEP messages matching a pattern"""
        sub_id = str(uuid.uuid4())
        subscriber_id = subscriber_id or f"subscriber_{sub_id[:8]}"
        
        subscription = Subscription(
            id=sub_id,
            subscriber_id=subscriber_id,
            pattern=pattern,
            callback=callback,
            websocket=websocket
        )
        
        # Add to appropriate pattern-based lists
        pattern_key = self._pattern_to_key(pattern)
        self.subscribers[pattern_key].append(subscription)
        self.stats["active_subscriptions"] += 1
        
        logging.info(f"New subscription: {subscriber_id} -> {pattern}")
        return sub_id
    
    def unsubscribe(self, subscription_id: str):
        """Unsubscribe from STEP messages"""
        for pattern_key, subs in self.subscribers.items():
            self.subscribers[pattern_key] = [s for s in subs if s.id != subscription_id and s.active]
        
        self.stats["active_subscriptions"] -= 1
        logging.info(f"Unsubscribed: {subscription_id}")
    
    def query(self, pattern: Dict, limit: int = 100) -> List[StepMessage]:
        """Query historical STEP messages"""
        matching_messages = []
        
        for step in reversed(self.message_history[-limit:]):
            if self._matches_pattern(step, pattern):
                matching_messages.append(step)
        
        return matching_messages
    
    def _process_messages(self):
        """Main message processing loop"""
        while self.running:
            try:
                if not self.message_queue.empty():
                    step = self.message_queue.get(timeout=1)
                    self._route_message(step)
                else:
                    time.sleep(0.01)  # Small sleep to prevent busy waiting
            except Exception as e:
                logging.error(f"Message processing error: {e}")
    
    def _route_message(self, step: StepMessage):
        """Route message to matching subscribers"""
        routed_count = 0
        
        for pattern_key, subscriptions in self.subscribers.items():
            for subscription in subscriptions[:]:  # Copy list to avoid modification during iteration
                if not subscription.active:
                    continue
                
                if self._matches_pattern(step, subscription.pattern):
                    success = self._deliver_message(step, subscription)
                    if success:
                        routed_count += 1
                    else:
                        # Remove failed subscription
                        subscription.active = False
        
        self.stats["messages_routed"] += routed_count
        logging.debug(f"Routed STEP {step.id} to {routed_count} subscribers")
    
    def _deliver_message(self, step: StepMessage, subscription: Subscription) -> bool:
        """Deliver message to a specific subscriber"""
        try:
            if subscription.callback:
                # Function callback
                subscription.callback(step)
                return True
            
            elif subscription.websocket:
                # WebSocket delivery
                try:
                    asyncio.run_coroutine_threadsafe(
                        subscription.websocket.send_text(step.json()),
                        asyncio.get_event_loop()
                    )
                    return True
                except:
                    return False
            
            return False
        
        except Exception as e:
            logging.warning(f"Delivery failed to {subscription.subscriber_id}: {e}")
            return False
    
    def _matches_pattern(self, step: StepMessage, pattern: Dict) -> bool:
        """Check if STEP message matches subscription pattern"""
        for dimension, criteria in pattern.items():
            step_data = getattr(step, dimension, None)
            
            if step_data is None:
                continue
                
            if isinstance(criteria, dict):
                # Match nested fields
                for field, value in criteria.items():
                    if field not in step_data or step_data[field] != value:
                        return False
            elif isinstance(criteria, str):
                # Simple string match
                if str(step_data) != criteria:
                    return False
        
        return True
    
    def _pattern_to_key(self, pattern: Dict) -> str:
        """Convert pattern to indexing key"""
        return json.dumps(pattern, sort_keys=True)
    
    def get_stats(self) -> Dict:
        """Get bus statistics"""
        return {
            **self.stats,
            "active_subscriptions": sum(len([s for s in subs if s.active]) 
                                      for subs in self.subscribers.values()),
            "queue_size": self.message_queue.qsize(),
            "history_size": len(self.message_history)
        }

# Initialize bus instance
bus = StepBus()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    bus.start()
    yield
    # Shutdown
    bus.stop()

# FastAPI app with lifespan
app = FastAPI(
    title="STEP-BUS", 
    description="Universal Event Bus for STEP Messages",
    lifespan=lifespan
)

@app.post("/step")
async def publish_step(step: StepMessage):
    """Publish a STEP message"""
    step_id = bus.publish(step)
    return {"step_id": step_id, "status": "published"}

@app.post("/subscribe")
async def create_subscription(pattern: Dict, subscriber_id: str = None):
    """Create a subscription pattern"""
    sub_id = bus.subscribe(pattern, subscriber_id=subscriber_id)
    return {"subscription_id": sub_id}

@app.delete("/subscribe/{subscription_id}")
async def remove_subscription(subscription_id: str):
    """Remove a subscription"""
    bus.unsubscribe(subscription_id)
    return {"status": "unsubscribed"}

@app.get("/query")
async def query_steps(pattern: Dict = None, limit: int = 100):
    """Query historical STEP messages"""
    pattern = pattern or {}
    steps = bus.query(pattern, limit)
    return {"steps": [step.dict() for step in steps]}

@app.get("/stats")
async def get_stats():
    """Get bus statistics"""
    return bus.get_stats()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, pattern: str = "{}"):
    """WebSocket subscription endpoint"""
    await websocket.accept()
    
    try:
        pattern_dict = json.loads(pattern)
        sub_id = bus.subscribe(pattern_dict, websocket=websocket)
        
        # Keep connection alive
        while True:
            data = await websocket.receive_text()
            # Handle subscription updates or keepalive
            
    except Exception as e:
        logging.error(f"WebSocket error: {e}")
    finally:
        # Cleanup subscription
        if 'sub_id' in locals():
            bus.unsubscribe(sub_id)

# Example Usage and Testing
def example_subscriber(step: StepMessage):
    """Example callback subscriber"""
    print(f"Received STEP: {step.event}")

if __name__ == "__main__":
    import uvicorn
    
    # Start the STEP-BUS server
    print("Starting STEP-BUS on http://0.0.0.0:8080")
    print("REST API: http://localhost:8080/docs")
    print("WebSocket: ws://localhost:8080/ws")
    
    uvicorn.run(
        app, 
        host="0.0.0.0", 
        port=8080, 
        log_level="info"
    )
