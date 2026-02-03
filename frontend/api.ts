import axios from 'axios';

const API_BASE = 'http://10.10.11.99:8000'; // Change if different

export const apifetchConversations = async (limit: number, offset: number, searchTerm: string) => {
  const response = await axios.get(`${API_BASE}/crisp_conversations`, {
    params: { limit, offset, searchTerm },
  });
  return response.data.data;
};

export const apifetchConversationsFiltered = async (limit: number, offset: number, searchTerm: string) => {
  const response = await axios.get(`${API_BASE}/crisp_conversations`, {
    params: { limit, offset, searchTerm },
  });
  return response.data.data;
};


export const fetchMessagesBySessionId = async (sessionId: string) => {
  const response = await axios.get(`${API_BASE}/table_full/view1_crisp_messages`, {
    params: { searchTerm: `session_id='${sessionId}'` }
  });
  return response.data.data;
};
