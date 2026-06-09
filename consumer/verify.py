from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "rest",
    **{
        "type": "rest",
        "uri": "http://localhost:8181",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
    },
)

print("=== Namespaces ===")
print(catalog.list_namespaces())

# --- Raw articles ---
print("\n=== raw.tagesschau_articles ===")
articles = catalog.load_table("raw.tagesschau_articles")
articles_data = articles.scan().to_arrow()
print(f"Rows: {articles_data.num_rows}")
for i in range(articles_data.num_rows):
    title = articles_data.column("title")[i].as_py()
    url = articles_data.column("url")[i].as_py()
    print(f"  {title}")
    print(f"    {url}")

# --- Tokenized sentences ---
print("\n=== processed.tagesschau_sentences ===")
sentences = catalog.load_table("processed.tagesschau_sentences")
sentences_data = sentences.scan().to_arrow()
print(f"Rows: {sentences_data.num_rows}")
for i in range(min(10, sentences_data.num_rows)):
    title = sentences_data.column("article_title")[i].as_py()
    idx = sentences_data.column("sentence_index")[i].as_py()
    sent = sentences_data.column("sentence")[i].as_py()
    preview = sent[:100] + "..." if len(sent) > 100 else sent
    print(f"  [{title} | #{idx}] {preview}")

if sentences_data.num_rows > 10:
    print(f"  ... and {sentences_data.num_rows - 10} more sentences")
