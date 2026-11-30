# PlanetBlox server

Runs the game website and the online servers (rooms, accounts, friends, saved games). No dependencies.

## Put it on Render (free)
1. Create a GitHub account if you do not have one. Make a new repository and upload everything in this folder (server.js, package.json, render.yaml, the public folder).
2. Go to render.com, sign up, click New > Blueprint (or New > Web Service), pick that repository.
   Settings if asked: Runtime Node, Build Command `echo no build`, Start Command `node server.js`, Plan Free.
3. The service is named planetblox-online-2026, so its address should be https://planetblox-online-2026.onrender.com. That link is the public game and PlanetBlox.exe already points to it. If Render says the name is taken and gives a different address, tell Claude and the exe will be rebuilt with it.

## Good to know
- Free Render services sleep after 15 minutes with no visitors and take up to a minute to wake. The exe wakes it during its 10 second loading screen.
- Free Render has no permanent disk, so accounts and games are wiped when the service restarts or redeploys. To keep them, add a Render Disk (paid), mount it at /data and set the environment variable DATA_DIR=/data.
- To update the game, replace public/index.html in GitHub. Render redeploys and everyone gets it next time they open the game.
