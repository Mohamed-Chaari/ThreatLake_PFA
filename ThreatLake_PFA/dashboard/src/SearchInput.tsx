interface SearchInputProps {
  value: string;
  onChange: (value: string) => void;
  placeholder: string;
}

// The IP filter box shared by the Alerts and Attackers tabs. Filtering
// happens in the browser over rows already loaded - no API call.
export default function SearchInput({ value, onChange, placeholder }: SearchInputProps) {
  return (
    <div className="search-input-wrap">
      <input
        type="text"
        className="search-input"
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder={placeholder}
      />
      {value && (
        <button type="button" className="search-clear" onClick={() => onChange("")} aria-label="Clear search">
          ×
        </button>
      )}
    </div>
  );
}
