class ToolExecutor:
    def __init__(self):
        self.tools = {}

    def register(self, func):
        """Registers a tool function by its name."""
        name = func._nexus_tool_name
        self.tools[name] = func._nexus_tool_func
        print(f"  🛠️ [Executor] Registered tool: {name}")

    def execute(self, tool_name: str, arguments: dict) -> str:
        """Looks up and executes a tool."""
        if tool_name not in self.tools:
            return f"Error: Tool '{tool_name}' not found."
        
        func = self.tools[tool_name]
        # Unpack dictionary arguments into keyword arguments
        return func(**arguments)