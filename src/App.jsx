import React, { useState, useEffect, useRef } from 'react';
import './App.css';

function App() {
  const [mainQueue, setMainQueue] = useState([]);
  const [dlq, setDlq] = useState([]);
  const [logs, setLogs] = useState([]);
  const [isProcessing, setIsProcessing] = useState(false);
  const [currentOffset, setCurrentOffset] = useState(100);

  const queueRef = useRef(mainQueue);
  const terminalEndRef = useRef(null);

  useEffect(() => { queueRef.current = mainQueue; }, [mainQueue]);
  useEffect(() => { terminalEndRef.current?.scrollIntoView({ behavior: "smooth" }); }, [logs]);

  const addLog = (type, message) => {
    const time = new Date().toLocaleTimeString();
    setLogs((prev) => [...prev, { id: Date.now() + Math.random(), time, type, message }].slice(-30));
  };

  const injectMessage = (type) => {
    const newMsg = {
      id: `msg-${Date.now().toString().slice(-4)}`,
      offset: currentOffset,
      payload: type === 'poison' ? 'data:{id:12, status:":fail"}' : `data:{user:"Client-${Math.floor(Math.random() * 100)}"}`,
      retries: 0,
      status: 'pending'
    };
    setCurrentOffset(prev => prev + 1);
    setMainQueue(prev => [...prev, newMsg]);
    addLog('info', `Ingress: Received Payload at Offset [${newMsg.offset}]`);
  };

  const processPayload = async (msg) => {
    return new Promise((resolve, reject) => {
      setTimeout(() => {
        if (msg.payload.includes(':fail')) reject(new Error('Poison Payload Detected'));
        else resolve('Success');
      }, 1000);
    });
  };

  const processNextMessage = async () => {
    if (isProcessing || queueRef.current.length === 0) return;
    
    setIsProcessing(true);
    const msg = queueRef.current[0];

    setMainQueue(prev => prev.map(m => m.id === msg.id ? { ...m, status: 'processing' } : m));
    
    try {
      await processPayload(msg);
      addLog('success', `channel.ack(msg): Successfully processed Offset [${msg.offset}]`);
      setMainQueue(prev => prev.filter(m => m.id !== msg.id));
    } catch (error) {
      const updatedRetries = msg.retries + 1;
      
      if (updatedRetries >= 3) {
        addLog('danger', `DLQ Routed: Offset [${msg.offset}] exceeded retry limits. Moved to Dead-Letter Queue.`);
        setMainQueue(prev => prev.filter(m => m.id !== msg.id)); 
        setDlq(prev => [...prev, { ...msg, retries: updatedRetries, status: 'dead' }]);
      } else {
        addLog('warning', `channel.nack(msg): Processing failed for Offset [${msg.offset}]. Retry ${updatedRetries}/3`);
        setMainQueue(prev => prev.map(m => m.id === msg.id ? { ...m, retries: updatedRetries, status: 'pending' } : m));
      }
    }
    setIsProcessing(false);
  };

  useEffect(() => {
    if (!isProcessing && mainQueue.length > 0) processNextMessage();
  }, [mainQueue, isProcessing]);

  const fixAndRequeue = (msgId) => {
    const msgToFix = dlq.find(m => m.id === msgId);
    if (!msgToFix) return;

    const fixedMsg = {
      ...msgToFix,
      payload: msgToFix.payload.replace(':fail', ':fixed'),
      retries: 0,
      status: 'pending'
    };

    setDlq(prev => prev.filter(m => m.id !== msgId));
    setMainQueue(prev => [...prev, fixedMsg]);
    addLog('info', `Requeued: Fixed payload for Offset [${fixedMsg.offset}] and pushed to main queue.`);
  };

  return (
    <div className="dashboard-wrapper">
      <header className="hero-header">
        <h1>
          <span className="icon-glow">📡</span> 
          <span style={{ color: '#38bdf8', textShadow: '0 0 15px rgba(56,189,248,0.4)' }}> Kafka</span> Message Broker Controller
        </h1>
        <p>Distributed Queues, Dead-Letter Isolation & Poison Message Shielding</p>
      </header>

      <div className="core-grid">
        {/* Panel 1: Controls */}
        <div className="glass-panel">
          <div className="panel-header">
            <h2>📥 Input Payload Channel</h2>
          </div>
          <div className="panel-body">
            <button onClick={() => injectMessage('normal')} className="cyber-btn btn-blue">
              Send Normal Message
            </button>
            <button onClick={() => injectMessage('poison')} className="cyber-btn btn-red">
              Send Poison Message (:fail)
            </button>
            
            <div className="system-specs">
              <div className="spec-row">
                <span>Active Topic:</span>
                <span className="highlight">fulfillment-events</span>
              </div>
              <div className="spec-row">
                <span>Worker Pool:</span>
                <span className="highlight">Group-A (1 Node)</span>
              </div>
            </div>
          </div>
        </div>

        {/* Panel 2: Main Queue */}
        <div className="glass-panel">
          <div className="panel-header">
            <h2>⚙️ Main Topic Partition Lane</h2>
            <span className="status-badge blue">{mainQueue.length} Active</span>
          </div>
          <div className="panel-body queue-lane">
            {mainQueue.length === 0 ? (
              <div className="empty-state">No messages in pipeline...</div>
            ) : (
              mainQueue.map((msg) => (
                <div key={msg.id} className={`data-packet ${msg.status} ${msg.retries > 0 ? 'warning' : ''}`}>
                  <div className="packet-header">
                    <span className="offset-tag">Offset: {msg.offset}</span>
                    {msg.retries > 0 && <span className="retry-tag">Retry: {msg.retries}/3</span>}
                  </div>
                  <div className="packet-payload">{msg.payload}</div>
                  {msg.status === 'processing' && <div className="processing-bar"></div>}
                </div>
              ))
            )}
          </div>
        </div>

        {/* Panel 3: DLQ */}
        <div className="glass-panel dlq-zone">
          <div className="panel-header">
            <h2>☠️ Dark DLQ Isolation Zone</h2>
            <span className="status-badge red">{dlq.length} Dead</span>
          </div>
          <div className="panel-body queue-lane">
            {dlq.length === 0 ? (
              <div className="empty-state dark">Zone is clear.</div>
            ) : (
              dlq.map((msg) => (
                <div key={msg.id} className="data-packet dead">
                  <div className="packet-header">
                    <span className="offset-tag">Offset: {msg.offset}</span>
                    <span className="failed-tag">CRASHED</span>
                  </div>
                  <div className="packet-payload">{msg.payload}</div>
                  <button onClick={() => fixAndRequeue(msg.id)} className="cyber-btn btn-green small">
                    🔧 Fix & Resubmit
                  </button>
                </div>
              ))
            )}
          </div>
        </div>
      </div>

      {/* Terminal Logs */}
      <div className="glass-panel terminal-panel">
        <div className="panel-header">
          <h2>📟 Broker Event Logs (ACK / NACK Monitor)</h2>
        </div>
        <div className="terminal-window">
          {logs.map((log) => (
            <div key={log.id} className={`log-line ${log.type}`}>
              <span className="time-stamp">[{log.time}]</span> 
              <span className="log-msg">{log.message}</span>
            </div>
          ))}
          <div ref={terminalEndRef} />
          {logs.length === 0 && <div className="log-line">_ Listening for events...</div>}
        </div>
      </div>
    </div>
  );
}

export default App;