import asyncio
import os
from math import ceil

from jobloom import DatabaseNamingConfig, JobLoom
from jobloom.postgres import PostgresBackend


async def main():
    async with await PostgresBackend.open(
        os.environ["JOBLOOM_DEMO_PG_DSN"],
        naming=DatabaseNamingConfig(table_prefix="reading_"),
        auto_migrate=True,
    ) as db:
        app = JobLoom(db)

        @app.task("article.reading_time")
        async def estimate(job):
            article = job.payload_json
            return {
                "title": article["title"],
                "seconds": ceil(len(article["body"]) / 5),
            }

        admission = await app.enqueue(
            "article.reading_time",
            {
                "title": "海边散步",
                "body": "清晨的海风吹过松林，小路的尽头是一片蓝色的大海。",
            },
        )
        await app.run_once()

        saved = await app.backend.get_job(admission.job.id)
        if saved.status != "completed":
            raise RuntimeError("Job did not complete")
        result = saved.result_json
        print(f"{saved.status} | {result['title']} | {result['seconds']} s")


if __name__ == "__main__":
    asyncio.run(main())
