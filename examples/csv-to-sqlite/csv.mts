export interface CsvRow {
  /** Line of the file the row starts on. */
  line: number;
  fields: string[];
}

/** Splits CSV text into rows as it arrives. Quoted fields may hold commas, quotes and line breaks. */
export async function* parseCsv(chunks: AsyncIterable<string>): AsyncGenerator<CsvRow> {
  let fields: string[] = [];
  let field = "";
  let quoted = false;
  let previous = "";
  let line = 1;
  let startLine = 1;

  for await (const chunk of chunks) {
    for (const char of chunk) {
      if (char === '"') {
        // A quote right after a closing quote stands for one quote inside the field.
        if (!quoted && previous === '"') field += '"';
        quoted = !quoted;
      } else if (quoted) {
        field += char;
      } else if (char === ",") {
        fields.push(field);
        field = "";
      } else if (char === "\n") {
        const row = { line: startLine, fields: [...fields, field] };
        fields = [];
        field = "";
        startLine = line + 1;
        if (!isBlank(row)) yield row;
      } else if (char !== "\r") {
        field += char;
      }
      if (char === "\n") line++;
      previous = char;
    }
  }

  if (quoted) throw new Error(`The row on line ${startLine} has a quote that is never closed`);
  const last = { line: startLine, fields: [...fields, field] };
  if (!isBlank(last)) yield last;
}

function isBlank(row: CsvRow): boolean {
  return row.fields.length === 1 && row.fields[0] === "";
}
