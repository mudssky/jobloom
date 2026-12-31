import asyncio

from jobloom import JobLoom
from jobloom.sqlite import SQLiteBackend


async def main():
    async with await SQLiteBackend.open("articles.db", auto_migrate=True) as db:
        app = JobLoom(db)
        article = {
            "slug": "seaside",
            "title": "海边散步",
            "body": "清晨的海风吹过松林，小路的尽头是一片蓝色的大海。",
        }
        admission = await app.enqueue("search.index", article)
        print("queued:", admission.job.id)


if __name__ == "__main__":
    asyncio.run(main())
