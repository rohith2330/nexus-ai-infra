import functools
from .schema import generate_schema

def Tool(name=None, description=None):
    """Decorator to mark a function as a Nexus Tool."""
    def decorator(func):
        # Attach metadata to the function object
        func._nexus_tool_name = name or func.__name__
        func._nexus_tool_desc = description or func.__doc__ or "No description provided."
        
        # Generate and attach the schema
        func._nexus_tool_schema = generate_schema(func)
        func._nexus_tool_func = func
        
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            return func(*args, **kwargs)
            
        return wrapper
    return decorator