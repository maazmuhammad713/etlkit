import type { CsvRow } from "./csv.mts";

export interface Customer {
  id: number;
  name: string;
  email: string;
  country: string;
  /** YYYY-MM-DD */
  signedUp: string;
  totalSpent: number;
}

/** Turns a raw row into a customer, or throws an error that says what is wrong with it. */
export function toCustomer({ fields }: CsvRow): Customer {
  if (fields.length !== 6) throw new Error(`Expected 6 columns, found ${fields.length}`);
  const [id, name, email, country, signedUp, totalSpent] = fields.map((f) => f.replace(/\s+/g, " ").trim());

  return {
    id: toNumber(id, "id"),
    name,
    email: toEmail(email),
    country: country.toUpperCase(),
    signedUp: toDate(signedUp),
    totalSpent: toNumber(totalSpent.replace(/^\$|,/g, ""), "total_spent"),
  };
}

function toNumber(text: string, column: string): number {
  if (!/^\d+(\.\d+)?$/.test(text)) throw new Error(`${column} is not a number: "${text}"`);
  return Number(text);
}

function toEmail(text: string): string {
  if (text === "") throw new Error("Email is missing");
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(text)) throw new Error(`Email is not valid: "${text}"`);
  return text.toLowerCase();
}

/** Accepts 2026-01-31 and 31/01/2026. */
function toDate(text: string): string {
  const iso = text.replace(/^(\d{2})\/(\d{2})\/(\d{4})$/, "$3-$2-$1");
  const date = new Date(`${iso}T00:00:00Z`);
  // JavaScript moves impossible dates such as 30 February into the next month.
  if (Number.isNaN(date.getTime()) || date.toISOString().slice(0, 10) !== iso) {
    throw new Error(`Date is not valid: "${text}"`);
  }
  return iso;
}
