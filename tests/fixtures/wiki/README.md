# Wikipedia dev/test sample

`enwiki-sample-pages-articles.xml` is a **handcrafted** sample in the layout of the official
MediaWiki XML export (`export-0.11`: `siteinfo`, `page`, `redirect title=…`, `revision`,
`text xml:space="preserve"`, XML-escaped wikitext). It is not an excerpt of a real dump:

- titles, redirects and category names follow English Wikipedia, but page IDs, revision IDs and
  the article texts are synthetic and shortened;
- it contains 66 pages: 46 articles in namespace 0, 16 redirects (one with a `#section` anchor) and
  4 pages in other namespaces (Talk, Wikipedia, Template, Category);
- it deliberately covers edge cases: infoboxes with nested templates, `<ref>` and HTML comments,
  disambiguation pages (`Pepper`, `Stock`, `Apple (disambiguation)`), a company (`Apple Inc.`),
  a person in food categories (`Gordon Ramsay`), a non-food page (`Water`) and an article
  without categories (`Kitchen`).

Join statistics computed on this sample only demonstrate the pipeline; they are not results for
the full Wikipedia dump.
