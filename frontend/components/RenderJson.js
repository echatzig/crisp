// components/RenderJSON.js
import React from 'react';

const RenderJSON = ({ data }) => {
  if (data === null || data === undefined) return <em>null</em>;

  // Primitive types
  if (typeof data !== 'object') return <span>{String(data)}</span>;

  // Arrays
  if (Array.isArray(data)) {
    return (
      <ul style={{ marginLeft: '1rem' }}>
        {data.map((item, index) => (
          <li key={index}>
            <RenderJSON data={item} />
          </li>
        ))}
      </ul>
    );
  }

  // Objects
  return (
    <ul style={{ marginLeft: '1rem' }}>
      {Object.entries(data).map(([key, value]) => (
        <li key={key}>
          <strong>{key}:</strong> <RenderJSON data={value} />
        </li>
      ))}
    </ul>
  );
};

export default RenderJSON;
