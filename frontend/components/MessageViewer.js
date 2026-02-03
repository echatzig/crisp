import React, { useEffect, useState } from 'react';
import { fetchMessagesBySessionId } from '../api';
import RenderJSON from './RenderJson';
// Import MarkdownIt and DOMPurify for rendering markdown safely
import MarkdownIt from 'markdown-it';
import DOMPurify from 'dompurify';

const md = new MarkdownIt({
  html: true,     // allow raw HTML in Markdown
  linkify: true,  // auto-link URLs
  breaks: true,   // ← this converts `\n` to <br>
});

const MessageViewer = ({ sessionId }) => {
  const [messages, setMessages] = useState([]);
  
  useEffect(() => {
    if (sessionId) {
      fetchMessagesBySessionId(sessionId).then(setMessages);
    }
  }, [sessionId]);

  return (
    <div style={{ padding: '10px', overflowY: 'scroll', width: '100%' }}>
      <h2 style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <a 
        href={`https://app.crisp.chat/website/${messages?.[0]?.website_id}/inbox/${sessionId}`} 
        target="_blank" rel="noopener noreferrer"
        >
          {messages?.[0]?.topic || messages?.[0]?.subject || messages?.[0]?.nickname || 'open message in crisp'}
        </a>

        <span style={{ fontSize: '0.9em', color: '#888' }}>
          {messages?.[0]?.website_id === "d926cc79-f852-48ee-a3ed-0dca8ef3f0fd" ? 'hoppa' : 'elife'}
        </span>        
      </h2>
      {messages.length === 0 ? (
        <p>No messages found.</p>
      ) : (

        <ul>
          {messages.map((msg) => {
            // Declare markdown here, before returning JSX
            const markdown = typeof msg.content === 'string' ? msg.content : '';
            //console.log('Markdown:', JSON.stringify(markdown));
            //console.log('msg.content:', markdown);

            const html = md.render(markdown || '');
            const safeHtml = DOMPurify.sanitize(html);


            return (
              
              <li key={msg.fingerprint} >
                <div>
                  <strong>{msg.from_role || 'System'}: {msg.user.nickname}</strong>
                  <br />
                  <br />
                  {msg.content?.namespace ? (
                    msg.content.namespace
                  ) : typeof msg.content === 'string' ? (
                    <div dangerouslySetInnerHTML={{ __html: safeHtml }} />
                  ) : msg.content ? (
                    <RenderJSON data={msg.content} />
                  ) : (
                    '[No text]'
                  )}
                </div>
                <br />
                <div>
                  <small>{new Date(parseInt(msg.timestamp)).toLocaleString()}</small>
                </div>
                <hr />
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
};

export default MessageViewer;
