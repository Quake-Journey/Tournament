'use strict';

module.exports = function introduceEnglish(c) {
  const tour = require('./introduction-en.json');
  c.introductionEn = tour;
  c.enSections = c.ruSections.map(original => {
    const copy = tour.sections.find(s => s.id === original.id);
    if (!copy) throw new Error('Missing English tour section: ' + original.id);
    return {...original, chapter: copy.chapter, title: {...original.title, en: copy.title},
      summary: {en: ''}, body: {en: copy.body}, bullets: {en: []}, callout: null};
  });
  const labels = ['Q2PRO-X','Networking and input','Visibility','AVFX and HDR','Chat and audio','Demos','Personal settings'];
  c.enNavGroups = c.ruNavGroups.map(([,ids],i) => [labels[i],ids]);
  c.ui.releaseCta.en = 'Download client'; c.ui.docsCta.en = 'Guides';
  c.ui.tagline.en = 'Quake II client by ly';
  c.meta.title.en = 'Q2PRO-X — Quake II by ly · Final release';
  c.meta.description.en = 'Q2PRO-X adds networking, visibility and input settings to Quake II, with chat translation, personal menus, demo analysis and OpenTDM-X bots for practice.';
  c.docsSection.title.en = 'Guides';
  c.docsSection.summary.en = 'The guides explain menu options, parameter values and setup steps. Read them here or download the DOCX files to keep an offline copy.';
  c.docs.Release_Notes.en.preview = '/q2pro-x/changes?lang=en';
  c.docs.Release_Notes.en.dynamicPreview = true;
  const revision = require('./guide-preview').revision;
  for (const d of Object.values(c.docs)) {
    if (d.en.preview.startsWith('/q2pro-x/docs-preview/en/'))
      d.en.preview += (d.en.preview.includes('?') ? '&' : '?') + 'appearance=' + revision;
  }
  const docs = {
    Interface_Fonts_Guide: ["Interface fonts", "Windows and TTF/OTF fonts for menus, console, browsers and HUD."],
    Documentation_Index: ['Getting started','Find the right guide, from installation to detailed settings.'],
    Release_Notes: ['Change history','Features and fixes added since the 1.5 release.'],
    Interface_Menu_Console_Guide: ['Menus, console and appearance','Colours, text sizes, dialogs, opacity and saving your own themes.'],
    Cvar_Command_Reference: ['Variable and command reference','What settings do, which values they accept and how to use console commands.'],
    Cvars_Cvar_Browser_Guide: ['Finding settings','Using the variable and command browser.'],
    Video_Visuals_Guide: ['Video and rendering','Display, lighting, shadows, post-processing and image quality.'],
    HDR_Guide: ['HDR','Brightness settings and output to an HDR monitor.'],
    Sound_Guide: ['Audio and music','Spatial audio, reverberation and music settings.'],
    Voice_Chat_Guide: ['Voice chat','Choose a microphone, room and voice transmission mode.'],
    Controls_Mouse_Zoom_Guide: ['Mouse and controls','Input modes, sensitivity, zoom and system shortcuts.'],
    Network_Play_Guide: ['Network play','Server rate, ping, prediction and movement smoothing.'],
    Network_God: ['Network God','Read connection indicators and investigate networking problems.'],
    Demo_Browser_Player_Guide: ['Demo browser and player','Find recordings, seek through them, choose a player and use the director.'],
    Game_Statistics_Demo_Auto_Statistics_Guide: ['Match statistics','Collect results from demos and review maps, opponents and match history.'],
    Live_Item_Timers_Guide: ['Item timers','Respawn countdowns and timer window settings.'],
    Startup_Intro_Settings_Guide: ['Startup intro','Intro scene, logo, music and how to turn them off.'],
    AVFX_Settings_Guide: ['AVFX weather and scenery','Rain, snow, water, fog and other environmental effects.'],
    AVFX_Presets_Guide: ['AVFX presets','Choose a scene, save your own settings and rename presets.'],
    AVFX_Advanced_Features_Guide: ['Materials, sky and creatures','Environment, reflections and celestial object settings.'],
    AVFX_Preset_Generator_Guide: ['AVFX preset generator','Set limits and generate new combinations of effects.'],
    Visual_Highlights_Guide: ['Model highlights and appearance','Colours, outlines, bloom, model parts and nickname presets.'],
    Single_Player_Mods_Guide: ['Single-player and mods','Campaign, mutators, practice and launching installed mods.'],
    AVFX_Contact_Effects_Guide: ['Blood and impact marks','Weapon effects, blood pools, craters, debris and contact presets.'],
    Particle_Families_Enable_RGB_Guide: ['Particles and their colours','Enable particle families and choose colours for standard effects and AVFX.'],
    Server_History_Reconnect_Guide: ['Connecting to servers','Connection history, reconnecting and console commands.'],
    Surface_Objects_Guide: ['Surface objects','Place and adjust environmental details.'],
    Lighting_Visibility_Presets_Guide: ['Lighting and visibility','Choose presets and save your own lighting settings.'],
    Health_Armor_Ambient_Guide: ['Health and armour ambience','Choose background audio for different player states.'],
    Audio_Assets_Guide: ['Custom sounds','Replace sounds and prepare audio files for the game.'],
    Hit_Feedback_Guide: ['Arena HUD and hit sounds','Track fight accuracy, set railgun and low ammo warnings, and choose a hit sound.'],
    Console_Chat_Translator_Guide: ['Chat translation','Select a language, translate visible messages and copy text.'],
    Console_Categories_Guide: ['Console categories','Horizontal and vertical tabs for different message types.'],
    Personal_Menus_Guide: ['Personal menus','Create sections, add settings and choose where they appear.'],
    OpenTDM_X_Guide: ['OpenTDM-X bots','Maps, opponents, behaviour presets and bot updates.'],
    Visual_Simplification_Guide: ['Simplifying map visuals','Patterns, colours and brightness for walls, floors and ceilings.'],
    Item_Animation_Guide: ['Item animation','Jumps, squash and stretch by item group.']
  };
  for (const d of c.docsSection.items) {
    if (!docs[d.key]) throw new Error('Missing English guide introduction: ' + d.key);
    d.title.en = docs[d.key][0]; d.desc.en = docs[d.key][1];
  }
  c.release.sectionTitle.en = 'Install Q2PRO-X';
  c.release.sectionSummary.en = 'Windows x64 · Requires original Quake II game data';
  c.release.sectionBody.en = ['The archive contains the client, OpenTDM-X bots and guides. Extract it into an existing Quake II or Q2PRO-X installation.'];
  c.release.quickStartTitle.en = 'Getting started on Windows';
  c.release.quickStartSummary.en = 'After installation, choose a server, the campaign or a bot game from the main menu.';
  c.release.quickStartSteps.en = [
    {title:'1. Find your Quake II folder',text:'It must contain a baseq2 directory with the original game data. Back up any personal configurations before updating.'},
    {title:'2. Extract the client',text:'Download the archive and extract its entire contents into your Quake II folder, allowing client files to be replaced.'},
    {title:'3. Launch the game',text:'Run Q2PRO-X.exe. Choose your screen resolution and mouse sensitivity, then start playing from the main menu.'}
  ];
  const captions = {
    about:['The client in use','Q2PRO-X logo'],
    'world-style':['Original map appearance','Map with visual simplification','Floor, wall and ceiling colours'],
    'server-rate':['Connection update rate in the console'],
    'personal-menus':['A personal section in the in-game menu','Adding and editing entries'],
    'interface-style':['Text, section and selection colours','Logo, glow and lightning','Version text colours and effects','Intro and music buttons','Music visualisation colours','Text shadows','Title, section and entry sizes','Selection with curved edges','Console button and tab colours','Factory colour themes','Six slots for personal themes','Dialog colours','Dialog text sizes','Dialog using the selected theme'],
    bots:['OpenTDM-X map, opponent and gameplay settings'],
    interface:['Console message categories','Chat translation with original player nicknames'],
    'system-keys':['Choosing system shortcuts to block'],
    avfx:['Materials, vegetation and steam','Planets, spacecraft and a black hole','Rain, storms and a modified sky','Snow on surfaces','Lightning above the map','Puddles and flowing water','Water surface viewed from below','Snow cover up close','Weapon impacts on water','Shot marks in snow','Factory AVFX presets'],
    hdr:['An in-game scene with HDR enabled','HDR brightness settings'],
    'avfx-presets':['Factory preset categories','Saving personal presets','AVFX preset generator'],
    laghax:['LAGHAX indicator','Smoothing settings','LAGHAX diagnostics'],
    'weapon-predict':['Weapon prediction settings','Rocket flight prediction','Checking prediction behaviour'],
    'movement-physics':['Movement behaviour options','Step smoothing'],
    sound:['Binaural headphone audio','Reverberation presets'],
    visuals:['Model highlight settings','Video settings','Players and items in a match','Model highlights','Visibility presets','Model glow in-game'],
    'visual-highlights':['Separate colours for model parts','Model part colour, brightness and opacity'],
    overlays:['Server browser and favourites','Switching mods','LAGHAX indicator during play'],
    'startup-intro':['Startup scene with the logo'],
    cvars:['Variable search and help','Console command search'],
    'network-play':['Connection status','Detected problems','Setting recommendations','Explanation of the readings'],
    voice:['Rooms and microphone settings'],
    demos:['Recording, player and viewing mode selection','Player paths and item timers in a demo','Personal demo statistics'],
    'single-player-mods':['Monsters and practice on a multiplayer map','Installed mods menu']
  };
  for (const s of c.enSections) s.images = s.images.map((img,i) => {
    const caption = img.file.startsWith('V16-') ? img.caption.en : (captions[s.id] && captions[s.id][i]);
    if (!caption) throw new Error('Missing English screenshot caption: ' + s.id + '/' + img.file);
    return {...img, caption: {...img.caption,en:caption},alt:{...img.alt,en:caption}};
  });
};
