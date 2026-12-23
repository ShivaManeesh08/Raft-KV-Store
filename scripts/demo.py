"""Private local three-node failover demonstration, no persistent side effects."""
import asyncio
from tests.cluster_harness import Cluster


async def main():
    c=Cluster(3)
    try:
        c.start()
        leader=await c.leader()
        print("Leader:",leader)
        print("PUT:",await c.client.put("greeting","hello"))
        print("GET:",await c.client.get("greeting"))
        await c.converged()
        c.kill(leader)
        print("Leader after crash:",await c.leader(set(c.members)-{leader}))
        print("Recovered GET:",await c.client.get("greeting"))
        c.start(leader)
        print("All nodes caught up at index:",await c.converged())
        print("DELETE:",await c.client.delete("greeting"))
        print("GET after DELETE:",await c.client.get("greeting"))
    finally:
        c.close()


if __name__=="__main__":
    asyncio.run(main())
