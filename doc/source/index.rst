.. NeuG documentation master file, created by
   sphinx-quickstart on Wed May 28 17:09:15 2025.
   You can adapt this file completely to your liking, but it should at least
   contain the root `toctree` directive.

NeuG documentation
==================

.. Add your content using ``reStructuredText`` syntax. See the
   `reStructuredText <https://www.sphinx-doc.org/en/master/usage/restructuredtext/index.html>`_
   documentation for details.


.. toctree::
   :maxdepth: 1
   :caption: Overview
   
   overview/introduction
   overview/releases

.. toctree::
   :maxdepth: 1
   :caption: Installation

   installation/installation

.. toctree::
   :maxdepth: 1
   :caption: Getting Started

   getting_started/getting_started

.. toctree::
   :maxdepth: 1
   :caption: Tutorials

   tutorials/tinysnb_tutorial
   tutorials/codegraph-openclaw-example
   tutorials/benchmark-neug-dual-mode

.. toctree::
   :maxdepth: 1
   :caption: Data I/O

   data_io/index
   data_io/load_data
   data_io/import_data
   data_io/export_data

.. toctree::
   :maxdepth: 1
   :caption: Cypher Manual

   cypher_manual/index
   cypher_manual/data_types
   cypher_manual/ddl_clause
   cypher_manual/dml_clause
   cypher_manual/expression/index
   cypher_manual/query_clauses/index
   cypher_manual/explain_profile
   cypher_manual/schema_introspection

.. toctree::
   :maxdepth: 1
   :caption: Extensions

   extensions/index
   extensions/vector_search
   extensions/fts_search
   extensions/load_parquet
   extensions/pattern_match

.. toctree::
   :maxdepth: 1
   :caption: Storage Indexes

   storage_index/index

.. toctree::
   :maxdepth: 1
   :caption: Transaction Management

   transaction/transaction.mdx
   transaction/explicit_transactions.mdx
   transaction/checkpoint.md
   transaction/transaction_model.md

.. toctree::
   :maxdepth: 1
   :caption: User Clients

   user_clients/cli.md

.. toctree::
   :maxdepth: 2
   :caption: API Reference

   Python API <reference/python_api/index>
   Node.js API <reference/nodejs_api/index>
   Java API <reference/java_api/index>
   Rust API <reference/rust_api/index>
   C API <reference/c_api/index>
   C++ API <reference/cpp_api/index>

.. toctree::
   :hidden:

   reference/rust_api/database
   reference/rust_api/connection
   reference/rust_api/query_result
   reference/c_api/database
   reference/c_api/connection
   reference/c_api/query_result

.. toctree::
   :maxdepth: 1
   :caption: Developer Guide

   development/dev_guide
   development/develop_extension
   development/code_style_guide
   development/error_code.md


Indices and tables
==================

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
