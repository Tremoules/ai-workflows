# Larger document analysis example

This synthetic corpus has 20 English documents across five topics, with four
documents per topic. Each document presents a different operational case.
Related cases share some background language by design, so this dataset also
exercises lexical overlap reporting.

The corpus contains 86,520 source bytes. Individual files range from 4,125 to
4,660 bytes. With the default T1 settings and the expected assignments, the
workflow makes 45 model requests and compares all 190 document pairs.

Use this directory as the CLI dataset with
`-dataset ../data/examples/document-analysis-large` from `engine/`.
`expected_assignments.json` is an answer key for checking classifications.
The workflow reads the source documents and topic definitions.
