import csv
import string

def find_replacement_char(input_file):
    """Find a character not used in the CSV."""
    used_chars = set()
    with open(input_file, mode='r') as file:
        for line in file:
            used_chars.update(line)
    all_chars = set(string.printable)  # All printable characters
    available_chars = all_chars - used_chars
    print(available_chars)
    if not available_chars:
        raise ValueError("No available characters to use as a replacement.")
    return next(iter(available_chars))  # Return the first available character

def preprocess_csv_for_cpp(input_file, output_file, max_line):
    """Replace the delimiter and write to a plain text file."""
    replacement_char = ';'
    print(f"Using replacement character: '{replacement_char}'")
    
    excluded_hash_count = 0
    line_count = 0
    
    with open(input_file, mode='r') as infile, open(output_file, mode='w') as outfile:
        csv_reader = csv.reader(infile, delimiter=',', quotechar='"')
        
        for i, row in enumerate(csv_reader):
            if i == 0:  # Skip the header
                continue
            if line_count >= max_line:  # Changed condition to use line_count
                print(f"Stopping at line_count {line_count}, max_line = {max_line}")
                break

            # Print debug info for the last few lines
            if line_count >= max_line - 3:
                print(f"Writing line {line_count}: {len(row)} fields")

            cleaned_row = [value.replace('#', '').replace('\n', '') for value in row]
            excluded_hash_count += sum(value.count('#') for value in row)

            outfile.write(replacement_char.join(cleaned_row) + '\n')
            line_count += 1

    print(f"Final line count: {line_count}")
    print(f"Excluded {excluded_hash_count} '#' characters from {input_file} while writing {output_file}")

# Example Usage
preprocess_csv_for_cpp('Traffic_Signs.csv', 'Traffic_Signs_pre_1000.txt', 1000)
preprocess_csv_for_cpp('Traffic_Signs.csv', 'Traffic_Signs_pre_5000.txt', 5000)
preprocess_csv_for_cpp('Traffic_Signs.csv', 'Traffic_Signs_pre_10000.txt', 10000)