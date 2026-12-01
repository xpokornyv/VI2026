"""Apache PyLucene index for Food.com recipes enriched with Wikipedia (Consultation 4).

The package is independent of the original JSON inverted index in ``crawler/indexer.py``.
Only ``lucene_index.engine`` (and modules that import it) need PyLucene; schema, data
loading and Wikipedia aggregation are plain Python so they can be unit tested anywhere.
"""
