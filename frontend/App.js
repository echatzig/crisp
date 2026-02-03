import { useEffect, useState, useCallback, useRef } from 'react';
import ConversationList from './components/ConversationList';
import MessageViewer from './components/MessageViewer';
import SearchBar from './components/SearchBar';

import { apifetchConversations,apifetchConversationsFiltered } from './api'; // Adjust the import path as needed

const App = () => {
  const [conversations, setConversations] = useState([]);

  const [offset, setOffset] = useState(0);
  const [hasMore, setHasMore] = useState(true);
  const [loading, setLoading] = useState(false);

  const [loadMore, setLoadMore] = useState(false);

  const [selectedSessionId, setSelectedSessionId] = useState(null);

  // for search functionality
  const [searchInput, setSearchInput] = useState("");
  const [searchTerm, setSearchTerm] = useState('');

  const loadingRef = useRef(false);
  const limit = 100;



  const fetchConversations = useCallback(async () => {
    if (loadingRef.current || !hasMore) return;
    loadingRef.current = true;
    setLoading(true);
    try {
      var res = [];
      if (searchTerm) {
        console.log('Fetching conversations with offset:', offset, 'searchTerm:', searchTerm);
        // Fetch conversations with pagination and search term
        console.log(' apiSearchTerm:', searchTerm);
        res = await apifetchConversationsFiltered(limit, offset, searchTerm);
      } else {
        console.log('Fetching conversations with offset:', offset);
        // Fetch conversations with pagination
        res = await apifetchConversations(limit, offset);
      }

      const newConversations = res || [];
      setConversations((prev) => [...prev, ...newConversations]);
      setOffset((prev) => prev + newConversations.length);
      if (newConversations.length < limit) setHasMore(false);
    } catch (err) {
      console.error('Failed to load conversations', err);
    } finally {
      loadingRef.current = false;
      setLoading(false);
    }
  });
  
  useEffect(() => {
    console.log('App useEffect[loadMore]: Fetching conversations');
    fetchConversations();
  }, [loadMore]);

  useEffect(() => {
    console.log('App useEffect: Fetching initial conversations');
    fetchConversations();
  }, []);
  
  // fetchConversations, searchTerm, offset, hasMore, loadingRef]); // Add searchTerm to dependencies


  const handleSearch = () => {
    console.log('handleSearch:: Search term:', searchInput);
    setSearchTerm(searchInput); // trigger useEffect
  };

  useEffect(() => {
    console.log('useEffect:: if (searchTerm !== "")', searchTerm);
    setConversations([]); // clear previous conversations
    setOffset(0); // reset pagination when search changes
    setLoading(false); // reset loading state
    setHasMore(true); // reset hasMore
    setLoadMore(!loadMore); // trigger loadMore to fetch new conversations
  }, [searchTerm]);


  return (
    <div style={{ display: 'flex', gap: '2rem', overflow: 'hidden' }}>
      <div
        style={{
          width: '30%',
          display: 'flex',
          flexDirection: 'column', // stack children vertically
          gap: '1rem',
          height: '100vh',
        }}
      >
        <SearchBar 
          searchInput={searchInput}
          setSearchInput={setSearchInput}
          onSearch={handleSearch}
        />  

        <ConversationList 
          onSelect={setSelectedSessionId} 
          conversations={conversations}
          loadMore={fetchConversations}
          hasMore={hasMore}
          loading={loading}        
        />
      </div>
      <div style={{ width: '70%', display: 'flex', gap: '2rem',  height: '100vh' }}>
        {selectedSessionId && <MessageViewer sessionId={selectedSessionId} />}
      </div>
    </div>
  );
};

export default App;
