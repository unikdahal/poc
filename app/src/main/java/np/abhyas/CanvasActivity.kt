package np.abhyas

import androidx.activity.ComponentActivity
import androidx.core.view.WindowCompat
import android.content.Context
import android.graphics.*
import android.graphics.drawable.GradientDrawable
import android.graphics.drawable.RippleDrawable
import android.content.res.ColorStateList
import android.view.*
import android.widget.*
import kotlin.math.roundToInt

private fun LinearLayout.params(weight:Float=0f)=LinearLayout.LayoutParams(
    if(weight>0) 0 else -1,-2,weight)

class Palette(val dark:Boolean) {
    fun shade(day:String,night:String)=Color.parseColor(if(dark) night else day)
    val paper=shade("#F5F7FC","#101421")
    val surface=shade("#FFFFFF","#1C2235")
    val ink=shade("#171F40","#F3F5FF")
    val soft=shade("#57627D","#B4BFDA")
    val line=shade("#E0E5F1","#30394F")
    val teal=shade("#394BC9","#B4C2FF")
    val wash=shade("#E8EDFF","#2C365A")
    val red=shade("#B4344E","#FFABB8")
    val blush=shade("#FFECED","#462738")
    val green=shade("#08745B","#6BE1BC")
    val mint=shade("#DFF7EE","#153C38")
    val amber=shade("#9C4A10","#FFC98C")
    val honey=shade("#FFF0DB","#493122")
    val violet=shade("#7343BC","#D1ADFF")
    val lilac=shade("#F1E9FF","#392952")
    val apricot=shade("#F69358","#FFAB76")
    val pine=Color.rgb(34,45,102)
    val lime=Color.rgb(184,232,255)
    val primary=shade("#4052D6","#A8BAFF")
    val onPrimary=shade("#FFFFFF","#101C51")
    fun tint(i:Int)=listOf(teal,amber,green,violet,red)[i%5]
    fun pastel(i:Int)=listOf(wash,honey,mint,lilac,blush)[i%5]
}

open class CanvasActivity:ComponentActivity() {
    var typeScale=1f
    val displayFace by lazy { resources.getFont(R.font.montserrat_bold) }
    val strongFace by lazy { resources.getFont(R.font.montserrat_semibold) }
    lateinit var top:LinearLayout
    fun LinearLayout.icon(i:Int,color:Int=colors.teal,size:Int=22) {
        addView(Glyph(this@CanvasActivity,i,color),LinearLayout.LayoutParams(dp(size),dp(size)).apply {gravity=Gravity.CENTER})
    }
    var colors=Palette(false)
    lateinit var root:LinearLayout
    lateinit var body:LinearLayout
    lateinit var scroll:ScrollView
    lateinit var foot:LinearLayout
    fun dp(i:Int)=(i*resources.displayMetrics.density).roundToInt()
    fun shape(fill:Int,line:Int=0,r:Int=18)=GradientDrawable().apply {
        setColor(fill);cornerRadius=dp(r).toFloat()
        if(line!=0) setStroke(dp(1),line)
    }
    fun View.pad(x:Int,y:Int=x) = setPadding(dp(x),dp(y),dp(x),dp(y))
    fun View.tap(action:()->Unit) {
        isFocusable=true
        background=RippleDrawable(ColorStateList.valueOf(0x224052D6),background?:shape(Color.TRANSPARENT),shape(Color.WHITE))
        setOnClickListener { action() }
    }
    fun LinearLayout.box(row:Boolean=false,fill:Int=0,stroke:Int=0,pad:Int=0,gap:Int=0,weight:Float=0f,
                         block:LinearLayout.()->Unit={}):LinearLayout {
        val v=LinearLayout(this@CanvasActivity)
        v.orientation=if(row) LinearLayout.HORIZONTAL else LinearLayout.VERTICAL
        if(row) {
            v.gravity=Gravity.CENTER_VERTICAL
            v.isBaselineAligned=false
        }
        if(fill!=0) v.background=shape(fill,stroke)
        v.pad(pad)
        addView(v,params(weight).apply{topMargin=dp(gap)})
        v.block()
        return v
    }
    fun LinearLayout.label(s:String,size:Int=15,color:Int=colors.ink,bold:Boolean=false,gap:Int=0,
                           weight:Float=0f,center:Boolean=false):TextView {
        val t=TextView(this@CanvasActivity)
        t.text=s;t.textSize=size*(if(size in 15..22)typeScale else 1f);t.setTextColor(color)
        t.typeface=when {
            !bold -> Typeface.DEFAULT
            size>=20 -> displayFace
            size>=14 -> strongFace
            else -> Typeface.create("sans-serif-medium",Typeface.NORMAL)
        }
        t.includeFontPadding=false
        if(bold && size>=14)t.letterSpacing=if(size>=20)-.032f else -.014f
        if(bold && size>=23)androidx.core.view.ViewCompat.setAccessibilityHeading(t,true)
        t.setLineSpacing(dp(2).toFloat(),1f)
        if(center)t.gravity=Gravity.CENTER
        val row=orientation==LinearLayout.HORIZONTAL
        addView(t,params(weight).apply{
            topMargin=dp(gap)
            // CENTER_VERTICAL applies an asymmetric top margin twice during positioning.
            // Anchor spaced controls to the top so their entire touch surface stays inside the row.
            if(row && gap>0)gravity=Gravity.TOP
        })
        return t
    }
    fun LinearLayout.kicker(s:String, gap:Int=18)=label(s.uppercase(),11,colors.soft,true,gap).apply { letterSpacing=.115f }
    fun LinearLayout.button(s:String,primary:Boolean=true,weight:Float=0f,gap:Int=10,click:()->Unit):TextView {
        val t=label(s,15,if(primary) colors.onPrimary else colors.teal,true,gap,weight,true)
        t.background=shape(if(primary) colors.primary else colors.wash,0,14)
        t.minHeight=dp(50);t.pad(9,13);t.tap(click)
        return t
    }
    fun LinearLayout.space(w:Int=10)=addView(Space(this@CanvasActivity),dp(w),1)
    fun LinearLayout.meter(progress:Int,hero:Boolean=false) {
        track(progress,if(hero)colors.lime else colors.primary,if(hero)0xff415589.toInt() else colors.line,6,10)
    }
    fun LinearLayout.track(progress:Int,color:Int=colors.primary,base:Int=colors.line,h:Int=5,gap:Int=8) {
        val bar=object:View(context) {
            val brush=Paint(Paint.ANTI_ALIAS_FLAG)
            override fun onDraw(canvas:Canvas) {
                val r=height/2f
                brush.color=base
                canvas.drawRoundRect(0f,0f,width.toFloat(),height.toFloat(),r,r,brush)
                brush.color=color
                if(progress>0)canvas.drawRoundRect(0f,0f,maxOf(height.toFloat(),width*progress.coerceAtMost(100)/100f),height.toFloat(),r,r,brush)
            }
        }.apply{contentDescription="${progress.coerceIn(0,100)} percent"}
        addView(bar,LinearLayout.LayoutParams(-1,dp(h)).apply{topMargin=dp(gap)})
    }
    fun LinearLayout.tile(title:String,subtitle:String="",action:(()->Unit)?=null) =
        box(true,colors.surface,colors.line,16,9) {
            box(weight=1f) {
                label(title,16,bold=true)
                if(subtitle.isNotBlank()) label(subtitle,14,colors.soft,gap=4)
            }
            if(action!=null) {space();icon(10,colors.soft,17);tap(action)}
        }
    fun frame() {
        root=LinearLayout(this).apply {orientation=LinearLayout.VERTICAL;setBackgroundColor(colors.paper)}
        window.statusBarColor=colors.paper;window.navigationBarColor=colors.paper
        WindowCompat.getInsetsController(window,window.decorView).apply {
            isAppearanceLightStatusBars=!colors.dark
            isAppearanceLightNavigationBars=!colors.dark
        }
        root.setOnApplyWindowInsetsListener { v,ins ->
            if(android.os.Build.VERSION.SDK_INT>=35) {
                val safe=ins.getInsets(WindowInsets.Type.systemBars() or WindowInsets.Type.displayCutout() or WindowInsets.Type.ime())
                v.setPadding(safe.left,safe.top,safe.right,safe.bottom)
            }
            ins
        }
        val side=((resources.configuration.screenWidthDp-620)/2).coerceAtLeast(0)
        fun LinearLayout.centerPane(){
            (layoutParams as LinearLayout.LayoutParams).apply{leftMargin=dp(side);rightMargin=dp(side)}
        }
        top=root.box().apply{centerPane()}
        scroll=ScrollView(this).apply{isVerticalScrollBarEnabled=false}
        body=LinearLayout(this).apply {orientation=LinearLayout.VERTICAL;pad(18,14)}
        scroll.addView(body,FrameLayout.LayoutParams(-1,-2))
        root.addView(scroll,LinearLayout.LayoutParams(-1,0,1f))
        scroll.centerPane()
        foot=root.box().apply{centerPane()}
        foot.setBackgroundColor(colors.surface)
        foot.elevation=dp(6).toFloat()
        setContentView(root)
        root.requestApplyInsets()
    }
}
