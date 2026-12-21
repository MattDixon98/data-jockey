/** A row of buttons, one of them chosen (a segmented control). */
export function Choice<T extends string>({ options, value, onChange }: {
  options: { key: T; label: string; title?: string }[];
  value: T;
  onChange: (value: T) => void;
}) {
  return (
    <div className="choice">
      {options.map((option) => (
        <button
          key={option.key}
          className={option.key === value ? "active" : undefined}
          aria-pressed={option.key === value}
          title={option.title}
          onClick={() => onChange(option.key)}
        >
          {option.label}
        </button>
      ))}
    </div>
  );
}
