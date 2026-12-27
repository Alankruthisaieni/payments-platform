"""Call one MCP tool by hand: python -m app.mcp_try <tool> [name=value ...]"""
import asyncio
import os
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def main(args: list[str]) -> None:
    server = StdioServerParameters(
        command=sys.executable, args=["-m", "app.mcp_server"], env=dict(os.environ)
    )
    async with stdio_client(server) as (read, write), ClientSession(read, write) as session:
        await session.initialize()
        if not args:
            for tool in (await session.list_tools()).tools:
                print(f"{tool.name}: {tool.description.splitlines()[0]}")
            return
        result = await session.call_tool(args[0], dict(a.split("=", 1) for a in args[1:]))
        for item in result.content:
            print(item.text)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
