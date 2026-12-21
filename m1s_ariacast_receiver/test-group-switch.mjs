import assert from 'node:assert/strict';

// Model the 0.37.43 "Include in M1S Media Group" switch. Selecting an idle
// member suspends it until switch.turn_off releases the individual player.
export function groupSwitch(g,entry,id='switch.room_include_in_m1s_media_group') {
  const ga=g.attributes,member=ga.member_diagnostics_by_entry_id[entry];
  const target=member.name+'@'+member.host;
  const sw={entity_id:id,state:'on',last_changed:'before',attributes:{
    friendly_name:member.name+' Include in M1S Media Group',icon:'mdi:speaker-multiple'}};
  const calls=[],hooks={};
  let revision=0;
  function change(on) {
    sw.state=on?'on':'off';sw.last_changed='T'+(++revision);
    for(const k of ['selected_hubs','ready_hubs','active_hubs','waiting_for_sync','individual_hubs']){
      ga[k]=ga[k].filter(x=>x!==target);
    }
    if(on) {
      ga.selected_hubs.push(target);ga.selected_hubs.sort();
      ga.waiting_for_sync.push(target);
    }
    member.state=on?'waiting_for_sync':'excluded';
  }
  async function service(path,body) {
    assert.equal(body.entity_id,id);
    assert.ok(['/services/switch/turn_on','/services/switch/turn_off'].includes(path));
    calls.push(path.split('/').pop());
    const on=path.endsWith('/turn_on');
    if(hooks.ignore)return [];
    change(on);
    const receipt=structuredClone(sw);
    if(hooks.changed)await hooks.changed(on);
    return [receipt];
  }
  return {id,entry,sw,calls,hooks,change,service};
}
