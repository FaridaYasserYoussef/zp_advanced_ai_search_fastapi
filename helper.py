from lxml import html
from tqdm import tqdm
import pyarrow.parquet as pq
import pyarrow.compute as pc
import pandas as pd
from collections import Counter, defaultdict
import re
from elasticsearch.helpers import bulk
from elasticsearch import Elasticsearch
import os
from openai import OpenAI
import json
from json_repair import repair_json

INDEX_NAME = "product_specs_index"

# from dotenv import load_dotenv
# load_dotenv()

es = Elasticsearch(
    os.getenv("ES_LINK"),
    api_key=os.getenv("ES_API_KEY"), request_timeout=60, max_retries=3, retry_on_timeout=True)

client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))

def category_exists(category_id):
    response = es.count(
        index=INDEX_NAME,
        query={
            "term": {
                "category_id": category_id
            }
        }
    )
    return response["count"] > 0

def fetch_master_keys(category_id, data_path):
    cat_df=pd.read_csv("category_id_to_path_table.csv")
    rows = cat_df.loc[cat_df["cat_ids"] == int(category_id), "paths"]

    if rows.empty:
        category_path = ""
        print(f"Category ID {category_id} not found")
    else:
        category_path = rows.iloc[0]
        print(f"Category Path: {category_path}")
    
    specs, skus, p_names, _ = fetch_items_from_parquet(data_path, str(category_id))
    df_summary = build_spec_summary_dataframe(specs)
    df_summary = df_summary[df_summary['unique_value_count'] > 1]
    if df_summary.empty:
        raise Exception(f"All keys for category {category_id} have single unique values")
    print(df_summary)
    raw_key_list = sorted(list(df_summary["spec_key"]))
    clusters = cluster_by_head_word (raw_key_list)
    master_keys = [c["master_key"] for c in clusters]
    def bulk_actions(specs_list, skus_list):
        for i, specs in enumerate(specs_list):
            yield {
                "_op_type": "index",
                "_index": INDEX_NAME,
                "_id": skus_list[i],                  # 👈 index as document _id
                "_source": {
                    "category_id": int(category_id),
                    "specs": [
                        {"key": k, "value": str(v)}
                        for k, v in specs.items()
                        if v is not None
                    ]
                }
            }
    if category_exists(int(category_id)) == False:
        bulk(
            es,
            bulk_actions(specs, skus),
            chunk_size=1000,     # tune: 500–5000
            request_timeout=120
        )
    cleaned_keys, prompt_tokens, completion_tokens = GPT_clean_Keys(str(master_keys),category_path)
    master_keys = json.loads(repair_json(cleaned_keys))["cleaned_keys"]
    master_keys=check_master_keys_null(master_keys, int(category_id))
    master_keys = [master_key.strip() for master_key in master_keys]
    master_keys = list(set(master_keys))
    return master_keys

    
def check_master_keys_null(master_keys, category_id):
    master_keys_final=[]
    for key in master_keys:
        vals_length=len(get_values_for_key(key, category_id))
        if vals_length==0:
            continue
        master_keys_final.append(key)
    return master_keys_final

def GPT_clean_Keys(raw_key_list,category_path):
    
    SYS_Info=f"""
Given a raw  list of keys  below and  category path
Your task is to remove redundant, duplicate , similar or semantically similar keys
if more than one key have the same meaning keep only one of them.
Objective is to return a compact list of unique keys that cover all the meanings in the raw list.
also consider the category path to help you decide which keys are more relevant to the category.
don't return keys that are meaningless or not relevant to the category.
Final list is expected to be much smaller than the raw list.



Output in json format: 
{{
  "cleaned_keys": [list of cleaned keys]
}}

      """

    USER_PROMPT=f"raw list of keys: {raw_key_list} \ncategory path: {category_path}"
    message_text=[
    {
      "role": "system",
      "content": SYS_Info
    },
    {
      "role": "user",
      "content": USER_PROMPT
    },

    ]
    print("master keys SYS_Info: ", SYS_Info)
    print("master keys USER_PROMPT: ", USER_PROMPT)
    completion = client.chat.completions.create(
    #model="gpt-35-turbo-16k",  
    #model="gpt-4.1-nano",
    #model="gpt-5-nano",
    #model="gpt-5-mini",
    model="gpt-4.1-mini",   
    messages = message_text,
    temperature=0,
    response_format={"type": "json_object"}
    
    )
    usage = completion.usage
    prompt_tokens = usage.prompt_tokens
    completion_tokens = usage.completion_tokens
    response = completion.choices[0].message.content
    return response, prompt_tokens, completion_tokens

# Function to filter items  by key-value pair in specs
def filter_by_key_value(key, value):
    query = {
        "query": {
            "nested": {
                "path": "specs",
                "query": {
                    "bool": {
                        "must": [
                            {"term": {"specs.key": key}},
                            {"term": {"specs.value": value}}
                        ]
                    }
                }
            }
        }
    }

    res = es.search(index=INDEX_NAME, body=query)
    return [hit["_id"] for hit in res["hits"]["hits"]]

# Function to get all unique values for a given key in specs
def get_values_for_key(key, category_id, size=100):
    query = {
        "size": 0,
        "query": {
            "term": { "category_id": category_id }  # filter by category
        },
        "aggs": {
            "specs": {
                "nested": {"path": "specs"},
                "aggs": {
                    "filtered": {
                        "filter": {"term": {"specs.key": key}},
                        "aggs": {
                            "values": {
                                "terms": {
                                    "field": "specs.value",
                                    "size": size
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    res = es.search(index=INDEX_NAME, body=query)
    return [b["key"] for b in res["aggregations"]["specs"]["filtered"]["values"]["buckets"]]



def extract_kv_pairs(html_text):
    if not html_text or not str(html_text).strip():
        return {}

    tree = html.fromstring(html_text)
    kv = {}

    tables = tree.xpath("//table")
    for table in tables:
        rows = table.xpath(".//tr")
        for r in rows:
            cells = r.xpath(".//td")
            if len(cells) == 2:
                key = cells[0].text_content().strip()
                val = cells[1].text_content().strip()
                if key and val and key.lower() != "unit":
                    kv[key] = val

    return kv



def fetch_items_from_parquet(path, category_id, show_progress=True):
    pf = pq.ParquetFile(path)
    skus = []
    p_names = []
    p_descriptions = []
    urls = []
    cols = ["sku", "name", "description", "category_id", "category_name", "url"]

    for rg in tqdm(range(pf.num_row_groups), desc="Scanning parquet"):
        table = pf.read_row_group(rg, columns=cols)

        mask = pc.equal(table["category_id"], category_id)
        filtered = table.filter(mask)

        if len(filtered):
            skus.extend(filtered["sku"].to_pylist())
            p_names.extend(filtered["name"].to_pylist())
            p_descriptions.extend(filtered["description"].to_pylist())
            urls.extend(filtered["url"].to_pylist())
    if not skus:
        return [], [], [], []

    specs = []

    for desc in tqdm(p_descriptions, desc="Extracting specs"):
        if not desc or not str(desc).strip():
            specs.append({})
            continue

        kv = extract_kv_pairs(desc)
        specs.append(kv)

    return specs, skus, p_names, urls



def build_spec_summary_dataframe(specs_list):
    key_freq = Counter()
    values_per_key = defaultdict(set)

    for spec in specs_list:
        if isinstance(spec, dict):
            # count how many times each key appears
            key_freq.update(spec.keys())

            # collect unique values per key
            for k, v in spec.items():
                if isinstance(v, list):
                    values_per_key[k].update(v)
                else:
                    values_per_key[k].add(v)

    # build dataframe rows
    rows = []
    for key in key_freq:
        unique_value_count = len(values_per_key[key])
        rows.append({
            "spec_key": key,
            "key_frequency": key_freq[key],
            "unique_value_count": unique_value_count,
            
        })

    # create dataframe and sort by key frequency descending
    df = pd.DataFrame(rows).sort_values(
        by="key_frequency",
        ascending=False
    ).reset_index(drop=True)
    print(df)
    return df



def normalize_head_word(text):
    # normalize case & spacing
    text = re.sub(r"\s+", " ", text.strip().lower())

    # extract first word only
    head = text.split(" ")[0]

    suffixes = ["ers", "er", "ing", "ed", "es", "s"]

    for suffix in suffixes:
        if head.endswith(suffix) and len(head) > len(suffix) + 1:
            return head[:-len(suffix)]

    return head


def cluster_by_head_word(strings):
    if not strings:
        return []

    clusters = []

    current_group = [strings[0]]
    current_norm = normalize_head_word(strings[0])

    for s in strings[1:]:
        s_norm = normalize_head_word(s)

        if s_norm == current_norm:
            current_group.append(s)
        else:
            representative = min(current_group, key=len)
            clusters.append({
                "master_key": representative,
                "look_up_keys": current_group
            })

            current_group = [s]
            current_norm = s_norm

    representative = min(current_group, key=len)
    clusters.append({
        "master_key": representative,
        "look_up_keys": current_group
    })

    return clusters


def fetch_cleaned_values(key, category_id):
    lv = get_values_for_key(key, int(category_id))
    n_out = len(lv)
    if n_out > 30:
        int(n_out * 0.3)
    if n_out<100:    
        res, _, _ = GPT_clean_values(key, lv, n_out)
        cleaned = json.loads(repair_json(res))["cleaned_values"]
    else:
        cleaned = lv
    return cleaned




def GPT_clean_values(Key,values_list,n_out):
    
    SYS_Info=f"""
You will be given a list of raw attribute values associated with a specific product specification 
Your task is to normalize, standardize, and clean these values for use in e-commerce filtering and searching.

Rules and Requirements:
1. Normalize all values so they use a consistent naming style, unit, and format.
2. Remove redundant, duplicate, semi-duplicate, or meaningless values.
3. only generate the best {n_out} of the cleaned values based on diversity , relevance, uniqueness  and importance.
4. you can ignore values that are outliers or not relevant like words, or phrases or sentences that co not logically constitute valid attribute values.
Output Format json:
Return only the final cleaned list of normalized values.
{{"cleaned_values": [list of cleaned values]}}
      """

    USER_PROMPT=f"Key: {Key}, list of values: {values_list} "
    message_text=[
    {
      "role": "system",
      "content": SYS_Info
    },
    {
      "role": "user",
      "content": USER_PROMPT
    },

    ]
    print("SYS_Info: ", SYS_Info)
    print("USER_PROMPT: ", USER_PROMPT)
    completion = client.chat.completions.create(
    #model="gpt-35-turbo-16k",  
    #model="gpt-4.1-nano",
    #model="gpt-5-nano",
    #model="gpt-5-mini",
    model="gpt-4.1-mini",   
    messages = message_text,
    temperature=0,
    response_format={"type": "json_object"}
    
    )
    usage = completion.usage
    prompt_tokens = usage.prompt_tokens
    completion_tokens = usage.completion_tokens
    response = completion.choices[0].message.content
    return response, prompt_tokens, completion_tokens



def fetch_products(key, cleaned_value, category_id):
    lv = get_values_for_key(key, int(category_id))
    print("lv: ", lv)
    res, _, _ = GPT_value_matcher(cleaned_value, str(lv))
    print("res: ", res)

    matched = json.loads(repair_json(res))["matched_values"]
    print("matched: ", matched)
    hits = filter_by_key_values_or(key, matched, category_id)
    print("hits are ", hits)
    outputs = fetch_products_by_skus(hits)
    return outputs




from elasticsearch import Elasticsearch

def fetch_products_by_skus(sku_list: list):
    """
    Fetch all products matching skus in sku_list.
    Returns a list of dicts with keys: sku, name, page_url
    """
    # Scroll parameters
    scroll_size = 1000  # number of docs per batch
    output = []

    # Build initial query
    query = {
        "query": {
            "terms": {  # exact match for multiple SKUs
                "sku.keyword": sku_list
            }
        },
        "_source": ["sku", "name", "page_url"]
    }

    # Initialize scroll
    response = es.search(
        index="zp_latest",
        body=query,
        scroll="2m",
        size=scroll_size
    )

    scroll_id = response["_scroll_id"]
    hits = response["hits"]["hits"]

    # Process first batch
    for hit in hits:
        source = hit["_source"]
        output.append({
            "sku": source.get("sku"),
            "name": source.get("name"),
            "page_url": source.get("page_url")
        })

    # Continue scrolling
    while len(hits) > 0:
        response = es.scroll(scroll_id=scroll_id, scroll="2m")
        scroll_id = response["_scroll_id"]
        hits = response["hits"]["hits"]

        for hit in hits:
            source = hit["_source"]
            output.append({
                "sku": source.get("sku"),
                "name": source.get("name"),
                "page_url": source.get("page_url")
            })

    # Clear scroll to free ES resources
    es.clear_scroll(scroll_id=scroll_id)

    return output



def get_possible_categories():
    response = es.search(
        index="zp_latest",
        size=0,
        aggs={
            "categories": {
                "terms": {
                    "field": "category_id.keyword",
                    "size": 10000
                },
                "aggs": {
                    "sku_count": {
                        "filter": {
                            "exists": {
                                "field": "sku"
                            }
                        }
                    }
                }
            }
        }
    )

    results = [
        {
            "category_id": bucket["key"],
            "sku_count": bucket["sku_count"]["doc_count"]
        }
        for bucket in response["aggregations"]["categories"]["buckets"]
        if bucket["sku_count"]["doc_count"] > 0
    ]
    print("results: ", results)
    return results



def GPT_value_matcher(value,values_list):
    
    SYS_Info="""
    you are a string matching agent.
you will be given a single attribute "value"  and a list of  values in "values_list".
Your task is to find the best matching  uniquevalues from the values_list for the given attribute value.

Output Format json:
Return only the unique final values that match the given attribute value.
{"matched_values": [list of unique matched values]}
      """

    USER_PROMPT=f"value: {value}, list of values: {values_list} "
    message_text=[
    {
      "role": "system",
      "content": SYS_Info
    },
    {
      "role": "user",
      "content": USER_PROMPT
    },

    ]

    completion = client.chat.completions.create(
    #model="gpt-35-turbo-16k",  
    #model="gpt-4.1-nano",
    #model="gpt-5-nano",
    #model="gpt-5-mini",
    model="gpt-4.1-mini",   
    messages = message_text,
    temperature=0,
    response_format={"type": "json_object"}
    
    )
    usage = completion.usage
    prompt_tokens = usage.prompt_tokens
    completion_tokens = usage.completion_tokens
    response = completion.choices[0].message.content
    return response, prompt_tokens, completion_tokens



def filter_by_key_values_or(key, values, category_id):
    query = {
        "query": {
            "bool": {
                "must": [
                    {"term": {"category_id": category_id}},  # filter by category
                    {
                        "nested": {
                            "path": "specs",
                            "query": {
                                "bool": {
                                    "must": [
                                        {"term": {"specs.key": key}}
                                    ],
                                    "should": [
                                        {"term": {"specs.value": v}} for v in values
                                    ],
                                    "minimum_should_match": 1
                                }
                            }
                        }
                    }
                ]
            }
        }
    }

    res = es.search(index=INDEX_NAME, body=query)
    return [hit["_id"] for hit in res["hits"]["hits"]]
