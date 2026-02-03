import React, { useRef, useEffect, useState } from 'react';
import { fetchConversations } from '../api';

const stateIcon = {
  unresolved: '❗',
  pending: '⏳',
  resolved: '✅',
};

const ConversationList = ({ onSelect, conversations, loadMore, hasMore, loading }) => {
  
  const [index, setIndex] = useState(0);
  const [search, setSearch] = useState("");
  //const [searchInput, setSearchInput] = useState("");

  const containerRef = useRef();

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const onScroll = () => {
      const { scrollTop, scrollHeight, clientHeight } = el;
      const nearBottom = scrollTop + clientHeight >= scrollHeight - 100;
      if (nearBottom && hasMore && !loading) {
        loadMore();
      }
    };

    el.addEventListener('scroll', onScroll);
    return () => el.removeEventListener('scroll', onScroll);
  }, [loadMore, hasMore, loading]);

  const handleSearch = () => {
    setSearch(searchInput); // trigger search when button is clicked
    // optionally, call your API or filter function here
  };  

  return (
    <div
      ref={containerRef}
      style={{
        overflowY: 'scroll',
        borderRight: '1px solid #ccc',
        padding: '10px',
      }}
    >


      <ul className="no-indent">
        {conversations.map((conv,index) => (
          <li 
            key={conv.session_id} 
            style={{ listStyleType: 'none' }} // 👈 removes the dot
           > 
            <button
              onClick={() => onSelect(conv.session_id)}
              style={{
                display: 'flex',
                alignItems: 'center',
                gap: '0.5rem',
                padding: '0.5rem',
                borderRadius: '5px',
                border: '1px solid #ccc',
                backgroundColor: '#f9f9f9',
                width: '100%',
                textAlign: 'left',
                cursor: 'pointer',
              }}
            >
              <span>{index+1}</span>
              <span>{stateIcon[conv.state] || '❔'}</span>
              <span>{conv.topic || conv?.metadata?.subject || conv?.metadata?.nickname || conv.participants.slice(0, 2).map(item => item.target).join(", ")+(conv.participants.length>2 ? ", ..." : "") || conv.session_id}</span>

              <span style={{ marginLeft: 'auto', textAlign: 'left' }}>
                {/* New left-aligned content */}
                {conv.website_id === "d926cc79-f852-48ee-a3ed-0dca8ef3f0fd" ? 'H' : 'E'}
              </span>              
            </button>
          </li>
        ))}
      </ul>

      {loading && <div>Loading more...</div>}
      {!hasMore && <div style={{ opacity: 0.5 }}>End of list</div>}
    </div>
  );
};

export default ConversationList;
