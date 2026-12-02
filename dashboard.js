import React, {useEffect, useState} from 'react';
import {createRoot} from 'react-dom/client';

const h = React.createElement;
function Dashboard() {
  const [token, setToken] = useState('');
  const [jobs, setJobs] = useState([]);
  const [selected, select] = useState('');
  const [history, setHistory] = useState([]);
  const [status, setStatus] = useState('');
  useEffect(() => {
    setJobs([]);
    setHistory([]);
    if (!token) return;
    const controller = new AbortController();
    async function get(path) {
      const response = await fetch(path, {
        headers: {Authorization:'Bearer '+token}, signal:controller.signal,
      });
      if (!response.ok) throw new Error('Request failed ('+response.status+')');
      return response.json();
    }
    async function refresh() {
      try {
        const list = await get('/v1/workflows');
        const detail = selected ? await get('/v1/workflows/'+selected) : null;
        if (controller.signal.aborted) return;
        setJobs(list);
        setHistory(detail?.history ?? []);
        setStatus('');
      } catch (error) {
        if (!controller.signal.aborted) {setJobs([]);setHistory([]);setStatus(error.message);}
      }
    }
    void refresh();
    const timer = setInterval(refresh, 2000);
    return () => {clearInterval(timer);controller.abort();};
  }, [token, selected]);
  return h(React.Fragment, null,
    h('h1', null, 'Dispatch operations'),
    h('label', null, 'Access token ', h('input', {type:'password',value:token,onChange:event=>setToken(event.target.value)})),
    h('p', {role:'status'}, status),
    h('table', null, h('caption', null, 'Latest workflows'),
      h('thead', null, h('tr', null, ...['Workflow','State','Attempts','Error'].map(label=>h('th',{key:label,scope:'col'},label)))),
      h('tbody', null, ...jobs.map(job=>h('tr',{key:job.id},
        h('td',null,h('button',{onClick:()=>select(job.id)},job.id)),h('td',null,job.state),
        h('td',null,job.attempts),h('td',null,job.error ?? ''))))),
    selected && h('section',null,h('h2',null,'Workflow audit'),h('ol',null,
      ...history.map((item,index)=>h('li',{key:index},new Date(item.at).toISOString()+' '+item.event+' '+(item.detail ?? ''))))));
}
createRoot(document.querySelector('#app')).render(h(Dashboard));
