"""One Unicode cleanup before any text guard or speech step."""
import re

_TABLE = str.maketrans({'\u00a0': ' ', '\u202f': ' ', '\u2009': ' ', '\u2007': ' ',
                        '\u2010': '-', '\u2011': '-', '\u2212': '-'})


def normalize_text(text):
    return text.translate(_TABLE) if isinstance(text, str) else text


def split_sentences(text):
    return [s for s in re.split(r'(?<=[.!?])\s+', str(text or '').strip()) if s]
