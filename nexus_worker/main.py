import redis
from .kafka_handler import KafkaHandler
from .redis_lock import DistributedLock
from .tool_executor import ToolExecutor

class Worker:
    def __init__(self, broker: str = "localhost:29092", redis_host: str = "localhost", redis_port: int = 6379):
        self.kafka = KafkaHandler(broker)
        # FIX: Pass host and port as separate arguments
        self.r = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
        self.executor = ToolExecutor()

    def register_tool(self, func):
        self.executor.register(func)

    def start(self):
        print("✅ [Worker] Started. Listening for tool requests...")
        for msg in self.kafka.consume():
            self._process_message(msg)

    def _process_message(self, msg: dict):
        agent_id = msg['agent_id']
        run_id = msg['run_id']
        tool_name = msg['tool_name']
        arguments = msg['arguments']
        tool_call_id = msg.get('tool_call_id', 'default_id')
        
        lock_key = f"nexus.idempotency:{agent_id}:{run_id}:{tool_name}"
        print(f"\n📩 [Worker] Received: {tool_name} for {agent_id}")

        # 1. Acquire Distributed Lock
        lock = DistributedLock(self.r, lock_key)
        if not lock.acquire():
            print(f"⚠️  [Worker] Lock exists. Skipping duplicate.")
            return

        # 2. Start Watchdog & Execute
        lock.start_watchdog()
        try:
            result = self.executor.execute(tool_name, arguments)
            
            # 3. Publish Response
            self.kafka.publish_response(agent_id, {
                "agent_id": agent_id,
                "run_id": run_id,
                "tool_name": tool_name,
                "tool_call_id": tool_call_id,
                "result": result,
                "status": "success"
            })
            print(f"✅ [Worker] Executed {tool_name}. Result published.")
            
        except Exception as e:
            print(f"❌ [Worker] Execution failed: {e}")
        finally:
            lock.release()