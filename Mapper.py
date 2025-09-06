#!/usr/bin/env python
"""mapper.py"""

import sys
import re

# A regular expression to find URLs within href attributes.
# The capturing group is changed to exclude the leading '/'
URL_REGEX = r'href=\"([^\"]+)\"'
url_pattern = re.compile(URL_REGEX, re.IGNORECASE)

# input comes from STDIN (standard input)
for line in sys.stdin:
    # remove leading and trailing whitespace
    line = line.strip()
    
    # Use the regex to find all URLs in the line
    urls = url_pattern.findall(line)
    
    # Emit each found URL with a count of 1
    for url in urls:
        # write the results to STDOUT (standard output);
        # what we output here will be the input for the
        # Reduce step, i.e. the input for reducer.py
        #
        # tab-delimited; the trivial word count is 1
        print('%s\t%s' % (url, 1))
