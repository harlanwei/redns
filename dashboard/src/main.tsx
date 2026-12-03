import './app.css'
import { render } from '@solidjs/web'
import App from './App'
import { initTheme } from './lib/utils/theme'

initTheme()

render(() => <App />, document.getElementById('app')!)
