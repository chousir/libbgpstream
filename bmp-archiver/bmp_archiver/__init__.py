"""bmp-archiver: 24/7 raw archiver for RouteViews (BMP/Kafka) and RIPE RIS-Live (JSON/ws).

Captures the *raw wire stream* from each source and writes it, per node, into
buffered, size-rolled, compressed files whose contents can be re-parsed by BGPKit.

This project deliberately does NOT use libbgpstream/bgpreader: those tools decode
BGP into pipe-delimited text and cannot emit the raw bytes BGPKit needs.
"""

__version__ = "1.0.0"
