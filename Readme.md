# GTA V

Designed By FKG.

Open `GTAV.html` in Chrome. It runs from the file itself: no server, no flags, no extensions.

## Setting up

1. Download this repository as a ZIP and extract it. You get `GTAV.html` and a `Source` folder.
2. Put your game data in `Source/Data`: the folder that holds `x64` and `common` (your existing data folder; the name does not matter).
3. Open `GTAV.html`. The bar at the bottom right takes you through the steps:
   - **Verifying Server**: the copy checks with the Arc Verification server that it may run. With no network, or no copy number left for it, the bar says **Could Not Verify Source**; reload once the server says yes.
   - **Select Source Folder** (only if Chrome has no remembered folder yet): press Enter and pick the folder that contains `GTAV.html` and `Source`. Choose "Allow on every visit" and the game finds it by itself next time.
   - **Select Engine Mode**: S for FPS Optimized, X for Graphics Optimized
   - **Starting Engine**, **Loading Engine**
   - **Select Game Mode**: S for Story Mode, X for Sandbox Mode (free roam in the Los Santos map)
   - **Starting** and **Loading** the mode you chose. In Story Mode, E offers **Erase Saved Data**; Enter confirms the deletion and Backspace cancels.

The loading screen plays "Homemade" by FKG, which starts with your first key press and fades out as the game appears.

The game saves into the browser's own storage, so progress comes back when you reopen the page in the same browser profile.

## Saves

`SaveExport.html` backs up and restores the game's saves. Open it in the same Chrome profile you play in, press "Download a backup", and keep the file `GTAVSaves.json`. "Restore a backup" puts a backup back (it replaces the saves in that browser).

## Controls

Mouse and keyboard as in the PC game. I/K, J/L and U/O stand in for the numpad's aircraft pitch, roll and target keys.

## Layout

- `Source/Engine`: the game program and its glue code
- `Source/Logic`: the engine and graphics workers, the file list the engine reads
- `Source/Shaders`: shader packs
- `Source/Textures`: native ASTC copies of the 1,900 biggest textures of the sample (Metal 1 texture pack), used on GPUs that offer ASTC and lack BC support, such as Mali; everything not in the pack is decoded as before
- `Source/Assets`: title screen art, logo, font, icon, loading music
- `Source/Data`: your game data (not part of this repository)
