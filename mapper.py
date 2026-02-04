#!/usr/bin/env python3
"""
Word Frequency Analyzer - Mapper Module
Processes text streams and emits token counts
"""
import sys
import re
from collections import defaultdict

class TokenProcessor:
    """Handles text tokenization and counting"""
    
    def __init__(self):
        self.pattern = re.compile(r'[a-z]+')
    
    def tokenize(self, text):
        """Extract lowercase words from text"""
        return self.pattern.findall(text.lower())
    
    def process_stream(self):
        """Process stdin line by line"""
        for record in sys.stdin:
            record = record.strip()
            if not record:
                continue
            
            tokens = self.tokenize(record)
            for token in tokens:
                yield token

def main():
    processor = TokenProcessor()
    
    for token in processor.process_stream():
        sys.stdout.write(f"{token}\t1\n")

if __name__ == "__main__":
    main()