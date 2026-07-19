import requests
from .schema import generate_schema

class Agent:
    def __init__(self, tools, control_plane_url="http://localhost:8081"):
        self.tools = tools
        self.control_plane_url = control_plane_url
        self._register_tools()

    def _register_tools(self):
        """Sends generated JSON schemas to the Go Control Plane."""
        schemas = [t._nexus_tool_schema for t in self.tools if hasattr(t, '_nexus_tool_schema')]
        
        print(f"📤 [SDK] Registering {len(schemas)} tools with Control Plane...")
        response = requests.post(
            f"{self.control_plane_url}/api/v1/tools/register", 
            json=schemas
        )
        
        if response.status_code == 200:
            print("✅ [SDK] Tools successfully registered!")
        else:
            print(f" [SDK] Failed to register tools: {response.text}")

    def run(self, agent_id, prompt):
        """Triggers the agentic loop in the Go Control Plane."""
        print(f"🚀 [SDK] Starting Agent '{agent_id}' with prompt: '{prompt}'")
        response = requests.post(
            f"{self.control_plane_url}/api/v1/agent/run",
            json={"agent_id": agent_id, "prompt": prompt}
        )
        print(f"📩 [SDK] Agent started. Status: {response.json()['status']}")