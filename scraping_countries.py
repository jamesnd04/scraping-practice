## request + beautifulsoup -> both do not automatically read robots.txt
import asyncio 
import os
import re
import json
import requests
from bs4 import BeautifulSoup
from openai import OpenAI
import asyncpg



client = OpenAI()

async def main():
    url = "https://www.scrapethissite.com/pages/simple/"

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    response = requests.get(url, headers=headers)
    soup = BeautifulSoup(response.text, "html.parser")
    
    """
    openai json extraction example 
    chat_response = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[
            {"role": "system", "content": "You are a helpful assistant that extracts structured JSON from a website. Take this HTML file and extract a structured JSON object"},
            {"role": "user", "content": text}
        ],
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "countries",
                "schema": {
                    "type": "object",
                    "properties": {
                        "countries": {"type": "array", "items": {"type": "object", "properties": {"name": {"type": "string"}, "capital": {"type": "string"}, "population": {"type": "number"}, "area": {"type": "number"}}}}
                    }
                }

            }
        }
    )
    print(chat_response.choices[0].message.content)
"""
    """
    clean and chunking example with workers to postgres
    
    """
    while soup.script:
        soup.script.extract()
    
    
    text = soup.text.replace("\n", "")
    split_by_population: list[str] = [chunk for chunk in re.split(r"(?=Population:)", text) if chunk.strip()]
    print("number of chunks: ", len(split_by_population))
    

    def extract_country_data(chunk: str) -> dict[str, any]:
        try:
            structured_response =  client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {"role": "system", "content": "You are a helpful assistant that extracts structured JSON from a website. Take this HTML file and extract a structured JSON object. If the element is not talking about a specific country, return an empty object."},
                {"role": "user", "content": chunk}
            ],
            response_format={"type": "json_schema", "json_schema": {"name": "countries", "schema": {"type": "object", "properties": {"countries": {"type": "array", "items": {"type": "object", "properties": {"name": {"type": "string"}, "capital": {"type": "string"}, "population": {"type": "number"}, "area": {"type": "number"}}}}}}}}
        )   
            print("structured response: ", structured_response.choices[0].message.content)
            if not json.loads(structured_response.choices[0].message.content)["countries"]:
                return None
            return json.loads(structured_response.choices[0].message.content)["countries"][0]
        except Exception as e:
            print("error extracting country data: ", e)
            return None

    
    dsn = os.getenv("POSTGRES_DSN", "postgresql:///scraping_practice")
    pool = await asyncpg.create_pool(dsn)
    await pool.execute(
        "CREATE TABLE IF NOT EXISTS countries (id SERIAL PRIMARY KEY, name VARCHAR(255), capital VARCHAR(255), population INTEGER, area INTEGER)"
    )

    async def save_entry_to_database(entry: dict[str, any]) -> None:
        if not entry:
            print("no entry found")
            return
        try:
            await pool.execute(
                "INSERT INTO countries (name, capital, population, area) VALUES ($1, $2, $3, $4)",
                entry["name"],
                entry["capital"],
                entry["population"],
                entry["area"],
            )
        except Exception as e:
            print("error saving entry to database: ", e)
    
    async def worker(queue: asyncio.Queue):
        while chunk := await queue.get():
            entry = extract_country_data(chunk)
            await save_entry_to_database(entry)
            queue.task_done()

    queue = asyncio.Queue()
    for chunk in split_by_population:
        queue.put_nowait(chunk)

    workers = [asyncio.create_task(worker(queue)) for _ in range(10)]
    await queue.join()
    for worker in workers:
        worker.cancel()
    await asyncio.gather(*workers, return_exceptions=True)
    

    print("database info: ", await pool.fetch("SELECT * FROM countries"))
    await pool.close()
   

    
    

if __name__ == "__main__":
    asyncio.run(main())

## structured outputs/ json mode


