const fs = require('fs');
const path = require('path');
const { Transform } = require('stream');

class DataProcessor {
  constructor(config = {}) {
    this.config = {
      batchSize: config.batchSize || 1000,
      delimiter: config.delimiter || ',',
      encoding: config.encoding || 'utf8',
      ...config
    };
    this.transformers = [];
    this.validators = [];
    this.filters = [];
  }

  addTransformer(fn) {
    if (typeof fn !== 'function') {
      throw new Error('Transformer must be a function');
    }
    this.transformers.push(fn);
    return this;
  }

  addValidator(fn) {
    if (typeof fn !== 'function') {
      throw new Error('Validator must be a function');
    }
    this.validators.push(fn);
    return this;
  }

  addFilter(fn) {
    if (typeof fn !== 'function') {
      throw new Error('Filter must be a function');
    }
    this.filters.push(fn);
    return this;
  }

  async processFile(inputPath, outputPath, options = {}) {
    const format = options.format || this.detectFormat(inputPath);

    switch (format) {
      case 'json':
        return this.processJSON(inputPath, outputPath);
      case 'csv':
        return this.processCSV(inputPath, outputPath);
      case 'txt':
        return this.processText(inputPath, outputPath);
      default:
        throw new Error(`Unsupported format: ${format}`);
    }
  }

  detectFormat(filePath) {
    const ext = path.extname(filePath).toLowerCase();
    switch (ext) {
      case '.json':
        return 'json';
      case '.csv':
        return 'csv';
      case '.txt':
        return 'txt';
      default:
        return 'txt';
    }
  }

  async processJSON(inputPath, outputPath) {
    const data = JSON.parse(fs.readFileSync(inputPath, this.config.encoding));
    const processed = await this.processArray(Array.isArray(data) ? data : [data]);

    fs.writeFileSync(outputPath, JSON.stringify(processed, null, 2));

    return { processed: processed.length, format: 'json' };
  }

  async processCSV(inputPath, outputPath) {
    const content = fs.readFileSync(inputPath, this.config.encoding);
    const lines = content.split('\n').filter(line => line.trim());

    if (lines.length === 0) {
      return { processed: 0, format: 'csv' };
    }

    const headers = lines[0].split(this.config.delimiter);
    const rows = lines.slice(1).map(line => {
      const values = line.split(this.config.delimiter);
      const obj = {};
      headers.forEach((header, i) => {
        obj[header.trim()] = values[i]?.trim() || '';
      });
      return obj;
    });

    const processed = await this.processArray(rows);

    const output = [
      headers.join(this.config.delimiter),
      ...processed.map(row =>
        headers.map(h => row[h] || '').join(this.config.delimiter)
      )
    ].join('\n');

    fs.writeFileSync(outputPath, output);

    return { processed: processed.length, format: 'csv' };
  }

  async processText(inputPath, outputPath) {
    const content = fs.readFileSync(inputPath, this.config.encoding);
    const lines = content.split('\n');

    const processed = await this.processArray(lines);

    fs.writeFileSync(outputPath, processed.join('\n'));

    return { processed: processed.length, format: 'txt' };
  }

  async processArray(data) {
    let result = [...data];

    for (const filter of this.filters) {
      result = result.filter(filter);
    }

    for (const validator of this.validators) {
      result = result.filter(item => {
        try {
          return validator(item);
        } catch (error) {
          return false;
        }
      });
    }

    for (const transformer of this.transformers) {
      result = result.map(transformer);
    }

    return result;
  }

  async processStream(inputPath, outputPath, options = {}) {
    return new Promise((resolve, reject) => {
      const readStream = fs.createReadStream(inputPath, { encoding: this.config.encoding });
      const writeStream = fs.createWriteStream(outputPath);

      let processed = 0;
      let buffer = '';

      const transformStream = new Transform({
        transform: async (chunk, encoding, callback) => {
          buffer += chunk.toString();
          const lines = buffer.split('\n');
          buffer = lines.pop();

          for (const line of lines) {
            if (line.trim()) {
              try {
                const data = options.parseJSON ? JSON.parse(line) : line;
                const result = await this.processArray([data]);

                if (result.length > 0) {
                  const output = options.parseJSON ? JSON.stringify(result[0]) : result[0];
                  this.push(output + '\n');
                  processed++;
                }
              } catch (error) {
                console.error('Processing error:', error.message);
              }
            }
          }

          callback();
        },
        flush: async (callback) => {
          if (buffer.trim()) {
            try {
              const data = options.parseJSON ? JSON.parse(buffer) : buffer;
              const result = await this.processArray([data]);

              if (result.length > 0) {
                const output = options.parseJSON ? JSON.stringify(result[0]) : result[0];
                this.push(output + '\n');
                processed++;
              }
            } catch (error) {
              console.error('Processing error:', error.message);
            }
          }
          callback();
        }
      });

      readStream
        .pipe(transformStream)
        .pipe(writeStream)
        .on('finish', () => resolve({ processed }))
        .on('error', reject);
    });
  }

  aggregate(data, groupBy, aggregations) {
    const groups = {};

    for (const item of data) {
      const key = typeof groupBy === 'function' ? groupBy(item) : item[groupBy];

      if (!groups[key]) {
        groups[key] = [];
      }

      groups[key].push(item);
    }

    const result = [];

    for (const [key, items] of Object.entries(groups)) {
      const aggregated = { [groupBy]: key };

      for (const [field, fn] of Object.entries(aggregations)) {
        aggregated[field] = fn(items);
      }

      result.push(aggregated);
    }

    return result;
  }

  sort(data, field, order = 'asc') {
    return [...data].sort((a, b) => {
      const aVal = typeof field === 'function' ? field(a) : a[field];
      const bVal = typeof field === 'function' ? field(b) : b[field];

      if (order === 'asc') {
        return aVal > bVal ? 1 : -1;
      } else {
        return aVal < bVal ? 1 : -1;
      }
    });
  }

  deduplicate(data, key) {
    const seen = new Set();
    return data.filter(item => {
      const value = typeof key === 'function' ? key(item) : item[key];
      if (seen.has(value)) {
        return false;
      }
      seen.add(value);
      return true;
    });
  }

  merge(datasets, key) {
    const merged = new Map();

    for (const dataset of datasets) {
      for (const item of dataset) {
        const keyValue = typeof key === 'function' ? key(item) : item[key];

        if (merged.has(keyValue)) {
          merged.set(keyValue, { ...merged.get(keyValue), ...item });
        } else {
          merged.set(keyValue, { ...item });
        }
      }
    }

    return Array.from(merged.values());
  }

  split(data, size) {
    const chunks = [];
    for (let i = 0; i < data.length; i += size) {
      chunks.push(data.slice(i, i + size));
    }
    return chunks;
  }

  getStats(data, field) {
    const values = data.map(item =>
      typeof field === 'function' ? field(item) : item[field]
    ).filter(v => typeof v === 'number');

    if (values.length === 0) {
      return null;
    }

    const sum = values.reduce((a, b) => a + b, 0);
    const mean = sum / values.length;
    const sorted = [...values].sort((a, b) => a - b);
    const median = sorted[Math.floor(sorted.length / 2)];
    const min = Math.min(...values);
    const max = Math.max(...values);

    return { sum, mean, median, min, max, count: values.length };
  }
}

module.exports = DataProcessor;

if (require.main === module) {
  const processor = new DataProcessor();

  processor.addFilter(item => item.age > 18);
  processor.addTransformer(item => ({
    ...item,
    fullName: `${item.firstName} ${item.lastName}`,
    processed: true
  }));

  const sampleData = [
    { firstName: 'John', lastName: 'Doe', age: 25 },
    { firstName: 'Jane', lastName: 'Smith', age: 17 },
    { firstName: 'Bob', lastName: 'Johnson', age: 30 }
  ];

  processor.processArray(sampleData).then(result => {
    console.log('Processed data:', result);
  });
}
