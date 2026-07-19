import inspect

TYPE_MAPPING = {
    str: "string",
    int: "integer",
    float: "number",
    bool: "boolean",
    list: "array",
    dict: "object"
}

def generate_schema(func) -> dict:
    """Inspects a Python function and generates an OpenAI-compatible JSON schema."""
    sig = inspect.signature(func)
    properties = {}
    required = []
    
    for param_name, param in sig.parameters.items():
        param_type = TYPE_MAPPING.get(param.annotation, "string")
        properties[param_name] = {
            "type": param_type,
            "description": f"The {param_name} to use for this tool."
        }
        if param.default is inspect.Parameter.empty:
            required.append(param_name)
            
    return {
        "type": "function",
        "function": {
            "name": func._nexus_tool_name,
            "description": func._nexus_tool_desc,
            "parameters": {
                "type": "object",
                "properties": properties,
                "required": required
                # Note: additionalProperties removed to prevent Groq 400 errors
            }
        }
    }