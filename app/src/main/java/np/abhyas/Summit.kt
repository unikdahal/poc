package np.abhyas

import android.graphics.*
import android.graphics.drawable.Drawable
import androidx.core.graphics.PathParser
import kotlin.math.min

/** The artwork scales independently of the text. A dark scrim keeps the title readable. */
internal class Summit(private val mode:Int,private val radius:Float): Drawable() {
    private val ink=Paint(Paint.ANTI_ALIAS_FLAG)
    private val clip=Path()
    private val horizon=listOf(
        0xff889ada to "M0 98 L62 94 97 114 170 86 192 90 207 78 235 94 290 72 321 77 352 61 375 74 V222 H0Z",
        0xff606eaf to "M0 144 L153 106 198 114 226 85 236 87 246 79 261 103 288 92 313 100 334 84 350 92 371 77 V222 H0Z",
        0xffc4d8ff to "M184 147 L221 113 240 105 256 87 264 83 271 72 281 69 295 49 309 75 315 78 329 98 337 95 366 132 370 199Z",
        0xfffff7ef to "M211 126 L241 103 256 87 264 83 271 72 281 69 295 49 288 77 286 73 274 94 269 90 263 101 256 99 242 116 237 112Z",
        0xff7383cc to "M295 49 L309 75 315 78 329 98 337 95 365 129 365 169 299 141 309 126 299 115 300 110 292 100 290 87 295 93 292 77 297 80Z",
        0xff4159a3 to "M295 49 L309 75 315 78 329 98 337 95 365 129 365 143 332 119 338 120 323 104 321 109 306 87 311 100Z",
        0xfff8fcff to "M295 49 L278 103 285 95 270 122 255 133 268 111 274 107 271 105 278 91 285 81Z",
        0xff9aace4 to "M295 78 L286 102 280 114 273 129 280 125 264 147 273 143 291 120 294 108 296 117 300 124 294 101 297 103Z",
        0xff4058a1 to "M0 173 L183 158 231 126 250 120 241 133 254 127 235 150 302 126 325 130 362 109 V210 H0Z",
        0xff293f83 to "M0 180 Q109 130 186 150 Q229 169 270 147 Q308 123 368 139 V216 H0Z",
        0xff182c64 to "M0 191 L0 129 Q98 107 172 146 Q222 179 266 164 Q316 146 370 154 V220 H0Z",
        0xff7289cd to "M183 210 Q246 181 279 179 Q304 178 282 174 Q240 168 300 156 Q319 153 349 152 Q282 161 289 165 Q296 168 315 170 Q351 179 306 187 L273 210Z",
        0xff101f4c to "M168 212 Q218 165 370 193 V217Z M257 213 Q308 170 371 155 V216Z"
    ).map{it.first.toInt() to PathParser.createPathFromPathData(it.second)}
    private val tree=PathParser.createPathFromPathData("M0 0 L-3 11 -1 10 -5 19 -2 18 -7 28 -1 26 -1 31 1 31 1 26 7 28 2 18 5 19 1 10 3 11Z")
    override fun draw(c:Canvas) {
        val w=bounds.width().toFloat()
        val h=bounds.height().toFloat()
        if(w==0f || h==0f)return
        c.save()
        c.translate(bounds.left.toFloat(),bounds.top.toFloat())
        clip.reset();clip.addRoundRect(0f,0f,w,h,radius,radius,Path.Direction.CW);c.clipPath(clip)
        val top=when(mode){1->0xff35347c;2->0xff125e80;else->0xff334bac}.toInt()
        val sky=when(mode){1->0xff9692ec;2->0xff70d7e3;else->0xffffb193}.toInt()
        ink.shader=LinearGradient(0f,0f,0f,h*.66f,intArrayOf(top,sky,0xfffce9cc.toInt()),floatArrayOf(0f,.68f,1f),Shader.TileMode.CLAMP)
        c.drawRect(0f,0f,w,h,ink)
        ink.shader=null
        val scale=min(w/360f,h/200f)
        c.save()
        c.translate(w-360*scale,h-200*scale);c.scale(scale,scale)
        ink.color=0x36fffcec
        c.drawCircle(254f,72f,46f,ink);c.drawCircle(254f,72f,32f,ink)
        ink.color=if(mode==1)0xffe9edff.toInt() else 0xffffe4af.toInt()
        c.drawCircle(254f,72f,22f,ink)
        ink.color=0xafffffff.toInt()
        for((x,y) in listOf(211 to 23,244 to 31,224 to 47,350 to 23,315 to 43,279 to 20,329 to 57,196 to 45)){
            c.drawCircle(x.toFloat(),y.toFloat(),1f,ink)
        }
        for((color,path) in horizon){ink.color=color;c.drawPath(path,ink)}
        ink.color=0xff101f4c.toInt()
        for(i in 0..17){
            val x=370-i*5
            val s=(.4f+(i*7%11)/9f)*(1-i*.03f)
            c.save();c.translate(x.toFloat(),158+i*2.6f-27*s);c.scale(s,s);c.drawPath(tree,ink);c.restore()
        }
        if(mode==2){
            ink.strokeWidth=2f;ink.color=0xff162554.toInt();c.drawLine(295f,51f,295f,19f,ink)
            ink.color=0xffff685b.toInt();c.drawPath(PathParser.createPathFromPathData("M296,19 L321,25 296,32Z"),ink)
        }
        c.restore()
        ink.shader=LinearGradient(0f,0f,w,0f,intArrayOf(0xff192659.toInt(),0xe0213275.toInt(),0x00213275),floatArrayOf(0f,.42f,.78f),Shader.TileMode.CLAMP)
        c.drawRect(0f,0f,w,h,ink)
        ink.shader=null
        c.restore()
    }
    override fun setAlpha(alpha:Int){ink.alpha=alpha}
    override fun setColorFilter(filter:ColorFilter?){ink.colorFilter=filter}
    @Deprecated("Deprecated by Android") override fun getOpacity()=PixelFormat.TRANSLUCENT
}
