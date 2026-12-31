import asyncio
import json
from pathlib import Path

from jobloom import JobLoom
from jobloom.sqlite import SQLiteBackend


async def main():
    async with await SQLiteBackend.open("articles.db") as db:
        app = JobLoom(db)

        @app.task("search.index")
        async def index_article(job):
            article = job.payload_json
            entry = {
                "slug": article["slug"],
                "title": article["title"],
                "excerpt": article["body"][:9],
            }
            data = json.dumps(entry, ensure_ascii=False)
            await asyncio.to_thread(
                Path("search-index.json").write_text, data, encoding="utf-8"
            )
            print("indexed:", job.id)

        await app.run_once()


if __name__ == "__main__":
    asyncio.run(main())
