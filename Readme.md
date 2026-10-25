# GTA V

Designed By FKG.

Open `GTAV.html` in Chrome. It runs from the file itself: no server, no flags, no extensions.

## Setting up

1. Download this repository as a ZIP and extract it. You get `GTAV.html` and a `Source` folder.
2. Put your game data in `Source/Data`: the folder that holds `x64` and `common` (your existing data folder; the name does not matter).
3. Open `GTAV.html`. Press Enter (or click Select Game Folder) and pick the folder that contains `GTAV.html` and `Source`.
4. Chrome can remember that folder. Choose "Allow on every visit" when it asks, and the game finds it by itself next time.

The game saves into the browser's own storage, so progress comes back when you reopen the page in the same browser profile.

## Saves

`SaveExport.html` backs up and restores the game's saves. Open it in the same Chrome profile you play in, press "Download a backup", and keep the file `GTAVSaves.json`. "Restore a backup" puts a backup back (it replaces the saves in that browser).

## Controls

Mouse and keyboard as in the PC game. I/K, J/L and U/O stand in for the numpad's aircraft pitch, roll and target keys.

## Layout

- `Source/Engine`: the game program and its glue code
- `Source/Logic`: the engine and graphics workers, the file list the engine reads
- `Source/Shaders`: shader packs
- `Source/Textures`: native ASTC copies of about 10,500 textures (Metal 1 texture pack), used on GPUs that offer ASTC and lack BC support, such as Mali; everything not in the pack is decoded as before
- `Source/Assets`: title screen art, logo, font, icon
- `Source/Data`: your game data (not part of this repository)
