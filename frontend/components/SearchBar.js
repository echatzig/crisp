import React from "react";

const SearchBar = ({ searchInput, setSearchInput, onSearch }) => {

  return (
    <div style={{ display: "flex", gap: "8px", border: "1px solid #ccc", padding: "8px", marginBottom: "10px" }}>
      <input
        type="text"
        value={searchInput}
        placeholder="Search conversations..."
        onChange={(e) => setSearchInput(e.target.value)}
        style={{ flex: 8 }} // 80%
        className="form-control"
      />
      <button
        onClick={onSearch}
        style={{ flex: 2 }} // 20%
        className="btn btn-primary"
      >
        Search
      </button>
    </div>
  );
};

export default SearchBar;
