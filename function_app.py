import azure.functions as func
import requests
import json
import logging
from urllib.parse import quote_plus
from typing import List, Dict, Optional
from datetime import datetime
import pytz
from concurrent.futures import ThreadPoolExecutor, as_completed
import random

app = func.FunctionApp()

class NewsScraper:
    def __init__(self, max_count: int = 50, after_date: str = None):
        self.NEWS_FETCH_ENDPOINT = "https://gnews-fetchnews.azurewebsites.net/api/fetchnews"
        self.ORIGINAL_URL_ENDPOINT = "https://grss-url.azurewebsites.net/api/getoriginalurl"
        self.CONTENT_EXTRACT_ENDPOINT = "https://epifny-crawl-mt.azurewebsites.net/api/extract-content"
        self.YOUTUBE_ENDPOINT = "http://34.54.140.121:8080/process-url"
        self.X_ENDPOINT = "https://epifny-x-crawl.ashydune-b66b0243.centralindia.azurecontainerapps.io/api/scrape-tweet"
        self.news_metadata = {}
        self.max_count = max_count
        self.after_date = after_date
        self.diagnostics = {
            "google_news_urls": [],
            "original_urls": [],
            "content_extraction_results": [],
            "errors": []
        }

    def fetch_news_urls(self, keywords: str) -> List[str]:
        try:
            # Add date to keywords if provided, otherwise use default
            keyword_query = keywords
            if self.after_date:
                keyword_query = f"{keywords}+after:{self.after_date}"
                
            payload = {"keywords": keyword_query, "max_count": self.max_count}
            response = requests.post(self.NEWS_FETCH_ENDPOINT, json=payload, timeout=180)
            
            # Log the raw response for debugging
            self.diagnostics["fetch_response"] = {
                "status_code": response.status_code,
                "content": response.text[:500]  # First 500 chars for debugging
            }
            
            response.raise_for_status()
            response_json = response.json()
            
            urls = []
            if isinstance(response_json, list):
                for item in response_json:
                    url = item.get('link', '')
                    if url:
                        urls.append(url)
                        self.news_metadata[url] = {
                            'title': item.get('title', ''),
                            'description': item.get('description', ''),
                            'date_published': item.get('pubDate', ''),
                            'source': item.get('source', '')
                        }
            elif isinstance(response_json, dict):
                urls = response_json.get('urls', [])
            
            self.diagnostics["google_news_urls"] = urls
            
            return urls
            
        except Exception as e:
            self.diagnostics["errors"].append(f"Fetch news error: {str(e)}")
            return []

    def get_original_url(self, google_news_url: str) -> Optional[str]:
        try:
            encoded_url = quote_plus(google_news_url)
            full_url = f"{self.ORIGINAL_URL_ENDPOINT}?url={encoded_url}"
            
            response = requests.get(full_url, timeout=180)
            response.raise_for_status()
            
            original_url = response.json().get('original_url')
            if original_url and google_news_url in self.news_metadata:
                self.news_metadata[original_url] = self.news_metadata[google_news_url]
                self.diagnostics["original_urls"].append(original_url)
            return original_url
            
        except Exception as e:
            self.diagnostics["errors"].append(f"Original URL error for {google_news_url}: {str(e)}")
            return None

    def process_keywords(self, keywords_list: List[str]) -> Dict:
        final_results = []
        
        try:
            for keyword in keywords_list:
                # Step 1: Fetch news URLs
              
                google_news_urls = self.fetch_news_urls(keyword)
             
                if not google_news_urls:
                    self.diagnostics["errors"].append(f"No URLs found for keyword: {keyword}")
                    continue
                
                # Step 2: Get original URLs concurrently
                original_urls = []
                with ThreadPoolExecutor(max_workers=25) as executor:
                    future_to_url = {executor.submit(self.get_original_url, url): url 
                                   for url in google_news_urls}
                    for future in as_completed(future_to_url):
                        original_url = future.result()
                        if original_url:
                            original_urls.append(original_url)
                
                if not original_urls:
                    self.diagnostics["errors"].append(f"No original URLs found for keyword: {keyword}")
                    continue

                # Step 3: Extract content concurrently
                with ThreadPoolExecutor(max_workers=25) as executor:
                    future_to_content = {executor.submit(self.extract_content, url, keyword): url 
                                       for url in original_urls}
                    for future in as_completed(future_to_content):
                        content = future.result()
                        if content:
                            final_results.append(content)
                            self.diagnostics["content_extraction_results"].append({
                                "url": content["url"],
                                "title": content["title"]
                            })
            
            return {
                "results": final_results,
                "diagnostics": self.diagnostics
            }
            
        except Exception as e:
            self.diagnostics["errors"].append(f"Process keywords error: {str(e)}")
            return {
                "results": [],
                "diagnostics": self.diagnostics
            }

    def extract_content(self, url: str, keyword: str) -> Optional[Dict]:
        try:
            if 'youtube.com' in url:
                payload = {"url": url}
                response = requests.post(self.YOUTUBE_ENDPOINT, json=payload, timeout=180)
            elif any(x_domain in url.lower() for x_domain in ['x.com', 'twitter.com']):
                payload = {"url": url}
                response = requests.post(self.X_ENDPOINT, json=payload, timeout=180)
            else:
                payload = {"urls": [url]}
                response = requests.post(self.CONTENT_EXTRACT_ENDPOINT, json=payload, timeout=180)
            
            response.raise_for_status()
            content_data = response.json()
            
            # Handle list response
            if isinstance(content_data, list) and content_data:
                content_data = content_data[0]  # Take first item if list
            
            # Handle case where content_data is still not a dict
            if not isinstance(content_data, dict):
                content_data = {'content': str(content_data)}
                
            metadata = self.news_metadata.get(url, {})
            return {
                'id': f"{keyword}{datetime.now(pytz.utc).strftime('%Y%m%d%H%M%S')}{random.randint(1000, 9999)}",
                'title': metadata.get('title', content_data.get('title', '')),
                'description': metadata.get('description', content_data.get('description', '')),
                'date_published': metadata.get('date_published', ''),
                'url': url,
                'date_scraped': datetime.now(pytz.utc).isoformat(),
                'keywords': [keyword],
                'content': content_data.get('content', ''),
                'source': metadata.get('source', '')
            }
        except Exception as e:
            self.diagnostics["errors"].append(f"Content extraction error for {url}: {str(e)}")
            return None

@app.route(route="final_gnews", auth_level=func.AuthLevel.ANONYMOUS)
def final_function(req: func.HttpRequest) -> func.HttpResponse:
    logging.info('Python HTTP trigger function processed a request.')

    try:
        req_body = req.get_json()
    except ValueError:
        return func.HttpResponse(
             "Please pass a valid JSON with 'keywords_list', 'max_count', and 'after_date' in the request body",
             status_code=400
        )

    keywords_list = req_body.get('keywords_list')
    max_count = req_body.get('max_count', 50)
    after_date = req_body.get('after_date')  # New parameter

    if not keywords_list:
        return func.HttpResponse(
             "Please provide 'keywords_list' in the request body",
             status_code=400
        )

    try:
        print("trying scraper")
        scraper = NewsScraper(max_count=max_count, after_date=after_date)  # Pass the date parameter
        result = scraper.process_keywords(keywords_list)
        
        return func.HttpResponse(
            json.dumps({
                "data": result["results"]
            }, ensure_ascii=False),
            mimetype="application/json",
            status_code=200
        )
        
    except Exception as e:
        return func.HttpResponse(
            json.dumps({
                "error": str(e)
            }),
            mimetype="application/json",
            status_code=500
        )