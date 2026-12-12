package np.abhyas

import android.app.Activity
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

class Palette(private val dark:Boolean) {
    fun shade(day:String,night:String)=Color.parseColor(if(dark) night else day)
    val paper=shade("#F5F6F1","#101C1B")
    val surface=shade("#FFFFFF","#1C2D2B")
    val ink=shade("#172E2A","#F0F5EB")
    val soft=shade("#506660","#B3C8C2")
    val line=shade("#DDE5DF","#344B46")
    val teal=shade("#116756","#9EE7CD")
    val wash=shade("#E0F1E9","#233F36")
    val red=shade("#A1392C","#FFAE9D")
    val blush=shade("#FCE9E2","#4A2A25")
    val pine=Color.rgb(15,64,56)
    val lime=Color.rgb(211,243,150)
}

class Ridge(context:Context):View(context) {
    private val p=Paint(Paint.ANTI_ALIAS_FLAG)
    private val path=Path()
    override fun onDraw(c:Canvas) {
        val w=width.toFloat()
        val h=height.toFloat()
        p.color=Color.rgb(255,183,118)
        c.drawCircle(w*.77f,h*.33f,h*.21f,p)
        fun mountain(col:Int,vararg xy:Float) {
            p.color=col
            path.reset()
            path.moveTo(0f,h)
            for(i in xy.indices step 2) path.lineTo(xy[i]*w,xy[i+1]*h)
            path.lineTo(w,h);path.close()
            c.drawPath(path,p)
        }
        mountain(0xff2e7165.toInt(), 0f,.83f,.18f,.48f,.31f,.77f,.58f,.05f,.87f,.79f,1f,.53f)
        mountain(0xff7fc9a5.toInt(),0f,.58f,.09f,.77f,.24f,.28f,.38f,.67f,.43f,.53f,.65f,.9f,.88f,.39f,1f,.67f)
        mountain(0xffd3f396.toInt(),0f,.77f,.2f,.97f,.52f,.38f,.72f,.9f,.84f,.67f,1f,.88f)
    }
}

open class CanvasActivity:Activity() {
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
        background=RippleDrawable(ColorStateList.valueOf(0x24008B71),background?:shape(Color.TRANSPARENT),shape(Color.WHITE))
        setOnClickListener { action() }
    }
    fun LinearLayout.box(row:Boolean=false,fill:Int=0,stroke:Int=0,pad:Int=0,gap:Int=0,weight:Float=0f,
                         block:LinearLayout.()->Unit={}):LinearLayout {
        val v=LinearLayout(this@CanvasActivity)
        v.orientation=if(row) LinearLayout.HORIZONTAL else LinearLayout.VERTICAL
        if(row) v.gravity=Gravity.CENTER_VERTICAL
        if(fill!=0) v.background=shape(fill,stroke)
        v.pad(pad)
        addView(v,params(weight).apply{topMargin=dp(gap)})
        v.block()
        return v
    }
    fun LinearLayout.label(s:String,size:Int=15,color:Int=colors.ink,bold:Boolean=false,gap:Int=0,
                           weight:Float=0f,center:Boolean=false):TextView {
        val t=TextView(this@CanvasActivity)
        t.text=s;t.textSize=size.toFloat();t.setTextColor(color)
        t.typeface=Typeface.create(if(bold) "sans-serif-medium" else "sans-serif",Typeface.NORMAL)
        t.setLineSpacing(dp(2).toFloat(),1f)
        if(center)t.gravity=Gravity.CENTER
        addView(t,params(weight).apply{topMargin=dp(gap)})
        return t
    }
    fun LinearLayout.kicker(s:String, gap:Int=18)=label(s.uppercase(),12,colors.teal,true,gap).apply { letterSpacing=.09f }
    fun LinearLayout.button(s:String,primary:Boolean=true,weight:Float=0f,gap:Int=10,click:()->Unit):TextView {
        val t=label(s,15,if(primary) colors.lime else colors.teal,true,gap,weight,true)
        t.background=shape(if(primary) colors.pine else colors.wash,0,14)
        t.minHeight=dp(50);t.pad(10,12);t.tap(click)
        return t
    }
    fun LinearLayout.space(w:Int=10)=addView(Space(this@CanvasActivity),dp(w),1)
    fun LinearLayout.meter(progress:Int,hero:Boolean=false) {
        val bar=ProgressBar(this@CanvasActivity,null,android.R.attr.progressBarStyleHorizontal)
        bar.progressTintList=ColorStateList.valueOf(if(hero) colors.lime else colors.teal)
        bar.progressBackgroundTintList=ColorStateList.valueOf(if(hero) 0xff38685d.toInt() else colors.line)
        bar.progress=progress.coerceIn(0,100)
        addView(bar,LinearLayout.LayoutParams(-1,dp(10)).apply {topMargin=dp(10)})
    }
    fun LinearLayout.tile(title:String,subtitle:String="",action:(()->Unit)?=null) =
        box(true,colors.surface,colors.line,16,9) {
            box(weight=1f) {
                label(title,17,bold=true)
                if(subtitle.isNotBlank()) label(subtitle,14,colors.soft,gap=4)
            }
            if(action!=null) {space();label("›",22,colors.teal,true).layoutParams.width=-2;tap(action)}
        }
    fun frame() {
        root=LinearLayout(this).apply {orientation=LinearLayout.VERTICAL;setBackgroundColor(colors.paper)}
        window.statusBarColor=colors.paper;window.navigationBarColor=colors.paper
        window.decorView.systemUiVisibility=if(colors.paper==Palette(false).paper)
            View.SYSTEM_UI_FLAG_LIGHT_STATUS_BAR or View.SYSTEM_UI_FLAG_LIGHT_NAVIGATION_BAR else 0
        root.setOnApplyWindowInsetsListener { v,ins ->
            if(android.os.Build.VERSION.SDK_INT>=35) {
                val safe=ins.getInsets(WindowInsets.Type.systemBars() or WindowInsets.Type.displayCutout() or WindowInsets.Type.ime())
                v.setPadding(safe.left,safe.top,safe.right,safe.bottom)
            }
            ins
        }
        scroll=ScrollView(this)
        body=LinearLayout(this).apply {orientation=LinearLayout.VERTICAL;pad(19,20)}
        scroll.addView(body,FrameLayout.LayoutParams(-1,-2))
        root.addView(scroll,LinearLayout.LayoutParams(-1,0,1f))
        foot=root.box(fill=colors.surface)
        setContentView(root)
        root.requestApplyInsets()
    }
}
