import {existsSync,writeFileSync,unlinkSync} from 'node:fs';
import {isSwitchId} from './membership.mjs';

// One private notification ID. Never dismiss any other HA notification.
const notification_id='m1s_ariacast_assignments';
const clean=value=>String(value??'').replace(/[^\p{L}\p{M}\d .,_()-]/gu,' ').replace(/\s+/g,' ').trim().slice(0,100);
const code=id=>'\x60'+id+'\x60';
const list=ids=>[...ids].sort().map(code).join(', ');
const transient=s=>['unknown','unavailable'].includes(s?.state);

// Use the very same candidates as the web editor. Raw registry ownership is
// needed too: an ID moved to another room is different from a missing ID.
function assignmentIssues({rows,entries,byId,members},settings,prior){
  const hubs=rows.filter(r=>r.id!=='group');
  if(!hubs.length||!Object.values(entries).some(id=>typeof id==='string'&&id))
    throw Error('M1S registry or diagnostics not ready');
  const titles=new Map();
  for(const row of hubs){
    const entry=row.id.slice(4),m=members[entry];
    if(!m?.host||!m.name)throw Error('Incomplete M1S member diagnostics');
    const alias=clean(settings.title(row.id,row.label));
    const name=clean(m.name);
    titles.set(entry,[...new Set([alias,name,clean(m.host)].filter(Boolean))].join(' · '));
  }
  const issues=new Map();
  let incomplete=false;
  for(const row of hubs){
    const entry=row.id.slice(4),m=members[entry];
    const keep=()=>{incomplete=true;if(prior.has(entry))issues.set(entry,prior.get(entry));};
    if(row.returnPending){keep();continue;}
    // An unchecked, already unselected speaker has no role in a cast.
    // An unchecked member still selected in HA needs a working switch.
    if(!settings.active(row.id)&&!row.selected)continue;
    if(['offline','playing_sound'].includes(m.state)){keep();continue;}
    const problems=[];
    function inspect(player){
      const field=player?'Media player':'Comutator de grup';
      const manual=player?settings.playerEntity(entry):settings.groupSwitch(entry);
      const auto=player?row.autoPlayer:row.autoSwitch;
      const candidates=player?row.players:row.switches;
      const id=manual||auto;
      const fail=reason=>{
        const replacement=manual&&auto&&auto!==manual&&candidates.some(c=>c.id===auto&&c.available)
          ?' Verifică '+code(auto)+'.':'';
        problems.push('- '+field+(id?' '+code(id):'')+' — '+reason+replacement);
      };
      if(!id){
        const ids=candidates.map(c=>c.id);
        if(ids.length>1)fail('există mai multe opțiuni. Alege manual dintre '+list(ids)+'.');
        else if(ids.length===1)fail('detectarea automată este neclară. Verifică '+code(ids[0])+'.');
        else {
          const known=player?[]:Object.keys(entries).filter(k=>isSwitchId(k)&&entries[k]===entry);
          if(known.some(k=>transient(byId.get(k))))return false;
          fail(known.length?'rolul de comutator de grup nu a fost confirmat pentru '+list(known)+'.':
            'nu a fost identificată nicio entitate compatibilă în HA.');
        }
        return true;
      }
      const owner=entries[id],state=byId.get(id);
      if(owner!==entry){
        if(titles.has(owner))fail('aparține hubului '+titles.get(owner)+'.');
        else if(owner||state)fail('nu este înregistrat la acest hub M1S.');
        else fail('ID-ul salvat nu mai există în HA.');
      }else if(!state)fail('entitatea nu are stare în HA. Verifică dacă este activată.');
      else if(transient(state))return false;
      else if(!candidates.some(c=>c.id===id&&c.available))
        fail(player?'entitatea nu este un player audio M1S compatibil.':'rolul de comutator de grup nu a fost confirmat.');
      else if(!player&&(state.state==='on')!==row.selected)
        fail('este '+code(state.state)+', dar HA raportează hubul '+(row.selected?'în grup.':'în afara grupului.'));
      return true;
    }
    const playerKnown=inspect(true),switchKnown=inspect(false);
    if(problems.length)issues.set(entry,'**'+titles.get(entry)+'**\n'+problems.join('\n'));
    else if(!playerKnown||!switchKnown)keep();
  }
  return {issues,incomplete};
}

export function createAssignmentAlerts({api,read,settings,log,paused,path,
  startupMs=10000,intervalMs=60000,confirmMs=15000,editMs=1000}){
  let closed=false,running=false,revision=0,timer;
  let published=new Map(),last=path&&existsSync(path)?null:'',candidate=null;
  function schedule(ms){
    clearTimeout(timer);
    if(!closed){timer=setTimeout(scan,ms);timer.unref();}
  }
  async function scan(){
    if(closed||running)return;
    if(paused()){schedule(confirmMs);return;}
    running=true;
    const version=revision;
    let next=intervalMs;
    try{
      const data=await read();
      if(closed||version!==revision||paused()){next=confirmMs;return;}
      const {issues:found,incomplete}=assignmentIssues(data,settings,published);
      const text=[...found.values()].sort().join('\n\n');
      // On restart the marker has no room names. An offline hub cannot
      // prove that the add-on's previous warning is safe to dismiss.
      if(last===null&&!text&&incomplete){candidate=null;return;}
      if(text===last){candidate=null;return;}
      if(candidate!==text){candidate=text;next=confirmMs;return;}
      if(text){
        await api('/services/persistent_notification/create',{
          notification_id,title:'M1S AriaCast · Verifică entitățile',
          message:text+'\n\nDeschide **M1S Cast → Playere M1S Cast** în Home Assistant. Verifică ID-urile de pe rândurile indicate, apoi apasă **Salvează**.'
        });
      }else await api('/services/persistent_notification/dismiss',{notification_id});
      published=found;last=text;candidate=null;
      log(text?'M1S assignment alert updated for '+found.size+' hub(s)':'M1S assignment alert cleared');
      // Remember only whether this add-on needs to clear an old alert on
      // restart. No HA names, states or credentials are persisted here.
      if(path){
        if(text)writeFileSync(path,'1',{mode:0o600});
        else if(existsSync(path))unlinkSync(path);
      }
    }catch(error){
      candidate=null;
      log('M1S assignment check deferred: '+error.message);
    }finally{
      running=false;
      schedule(version!==revision?editMs:next);
    }
  }
  return {
    start(){schedule(startupMs);},
    changed(){revision++;candidate=null;if(!running)schedule(editMs);},
    close(){closed=true;clearTimeout(timer);}
  };
}
