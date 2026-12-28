/** "Jessica Speers" → "Jessica S." for tight spots. */
export const shortName = (name?: string) => {
  if (!name) return "";
  const [a, ...b] = name.split(" ");
  return b.length ? `${a} ${b[b.length - 1][0]}.` : a;
};
