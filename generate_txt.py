import csv

def generate_txt_files(csv_file_path):
    try:
        # Read the CSV file
        with open(csv_file_path, 'r', newline='', encoding='utf-8') as csv_file:
            csv_reader = csv.reader(csv_file)
            
            # Skip the header row
            header = next(csv_reader)

            # Create subsets of the data
            data_1000 = []
            data_5000 = []
            data_10000 = []

            for i, row in enumerate(csv_reader):
                line = ','.join(row)  # Join the row values with commas
                if i < 1000:
                    data_1000.append(line)
                if i < 5000:
                    data_5000.append(line)
                if i < 10000:
                    data_10000.append(line)

            # Write the data subsets to text files
            with open('TrafficSigns_1000.txt', 'w', encoding='utf-8') as f_1000:
                f_1000.write('\n'.join(data_1000))

            with open('TrafficSigns_5000.txt', 'w', encoding='utf-8') as f_5000:
                f_5000.write('\n'.join(data_5000))

            with open('TrafficSigns_10000.txt', 'w', encoding='utf-8') as f_10000:
                f_10000.write('\n'.join(data_10000))

            print("Files generated successfully: TrafficSigns_1000.txt, TrafficSigns_5000.txt, TrafficSigns_10000.txt")

    except Exception as e:
        print(f"An error occurred: {e}")

# Replace 'your_dataset.csv' with the actual path to your CSV file
csv_file_path = './Traffic_Signs.csv'
generate_txt_files(csv_file_path)
