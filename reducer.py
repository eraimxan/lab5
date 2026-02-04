#!/usr/bin/env python3
"""
Word Frequency Aggregator - Reducer Module
Accumulates counts from distributed mappers efficiently
"""
import sys
from typing import Dict, Tuple

class CountAggregator:
    """Handles streaming aggregation of word counts"""
    
    def __init__(self, sort_output: bool = True):
        self.sort_output = sort_output
        self.current_key = None
        self.current_sum = 0
    
    def process_stream(self) -> Dict[str, int]:
        """Process stdin and return aggregated counts"""
        aggregated = {}
        
        for record in sys.stdin:
            record = record.strip()
            if not record:
                continue
            
            try:
                key, value = record.split('\t', 1)
                count = int(value)
                
                if key in aggregated:
                    aggregated[key] += count
                else:
                    aggregated[key] = count
            except (ValueError, TypeError):
                # Skip malformed records
                continue
        
        return aggregated
    
    def emit_results(self, results: Dict[str, int]):
        """Output results in required format"""
        if self.sort_output:
            items = sorted(results.items())
        else:
            items = results.items()
        
        for term, total in items:
            sys.stdout.write(f"{term}\t{total}\n")

def main():
    processor = CountAggregator(sort_output=True)
    
    try:
        aggregated_counts = processor.process_stream()
        processor.emit_results(aggregated_counts)
    except Exception as e:
        sys.stderr.write(f"Reducer error: {e}\n")
        sys.exit(1)

if __name__ == "__main__":
    main()