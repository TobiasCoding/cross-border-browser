# Limpiar procesos anteriores

## 1. Buscamos los PIDs
PIDS=$(sudo lsof -i:5000 | grep python3 | awk '{print $2}')

## 2. Verificamos si la variable tiene contenido
if [ -z "$PIDS" ]; then
    echo "No se encontro ningun proceso python en el puerto 5000."
else
    echo "Terminando procesos:"
    echo $PIDS
    echo $PIDS | xargs sudo kill -9
    echo "Procesos eliminados correctamente."
fi

## Mata cualquier proceso rebelde de Xvfb o Chrome
pkill -9 -f Xvfb
pkill -9 -f chrome

# Borra los archivos de bloqueo  anteriores
sudo rm -rf /tmp/.X*-lock
sudo rm -rf /tmp/.X11-unix

# Activa entorno
source venv/bin/activate

# Define variable de entorno para audio
export PULSE_SINK=remote_audio

# Levanta la aplicacion
xvfb-run -a -s "-screen 0 1280x720x24 -ac +extension GLX +render" python3 cloud_browser.py
#xvfb-run --server-args="-screen 0 1280x720x24" python3 cloud_browser.py
